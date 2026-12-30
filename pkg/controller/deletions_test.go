package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func TestDeletionTracker(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	deleting := func(name, uid string, since time.Time) substrate.ActorInfo {
		return substrate.ActorInfo{Name: name, UID: uid, Deleting: true, DeleteSince: since}
	}
	var tracker DeletionTracker
	for i, step := range []struct {
		at      time.Duration
		exited  []substrate.ActorInfo
		count   int
		wantAge time.Duration
	}{
		{0, []substrate.ActorInfo{{Name: "crashed", UID: "1"}}, 0, 0},
		{0, []substrate.ActorInfo{deleting("a", "1", start.Add(-time.Minute)), deleting("b", "1", time.Time{})}, 2, time.Minute},
		// A later update time does not reset the age.
		{time.Minute, []substrate.ActorInfo{deleting("a", "1", start.Add(50*time.Second)), deleting("b", "1", time.Time{})}, 2, 2 * time.Minute},
		// Only b is left. It was first seen at the start.
		{2 * time.Minute, []substrate.ActorInfo{deleting("b", "1", time.Time{})}, 1, 2 * time.Minute},
		// The same name with another UID is a new deletion. A time after the sweep start is not used.
		{3 * time.Minute, []substrate.ActorInfo{deleting("b", "2", start.Add(time.Hour))}, 1, 0},
		{4 * time.Minute, nil, 0, 0},
		// An actor that comes back starts again.
		{5 * time.Minute, []substrate.ActorInfo{deleting("b", "2", time.Time{})}, 1, 0},
	} {
		if count, age := tracker.Observe(step.exited, start.Add(step.at)); count != step.count || age != step.wantAge || len(tracker) != step.count {
			t.Errorf("step %d: count = %d, age = %v, tracked = %d; want %d, %v", i, count, age, len(tracker), step.count, step.wantAge)
		}
	}
}

func TestReapPublishesDeletionAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const id = `{atespace="a",pool="pool",pool_namespace="ns",scale_set="s"} `
		m := NewMetricsWithIdentity("ns", "pool", "a", "s")
		var listErr error
		rt := &fakeRuntime{seed: "gs", deleteErr: status.Error(codes.Aborted, "conflict")}
		c := New(Config{MaxRunners: 4}, &fakeProvider{}, listErrRuntime{rt, &listErr}, m, nil)
		sweep := func(count, age string, exited ...substrate.ActorInfo) {
			t.Helper()
			rt.exitedList = exited
			c.Reap(t.Context())
			wantSeries(t, m, "ate_ci_runner_deleting_actors"+id+count, "ate_ci_runner_oldest_deletion_age_seconds"+id+age)
		}
		stuck := substrate.ActorInfo{Name: "tag-refresh-1", UID: "u", Deleting: true, DeleteSince: time.Now().Add(-30 * time.Second)}
		sweep("1", "30", stuck, substrate.ActorInfo{Name: "ci-runner-crashed", UID: "c"})
		time.Sleep(time.Minute)
		stuck.DeleteSince = time.Now() // each delete attempt bumps the update time
		sweep("1", "90", stuck)
		// A failed listing says nothing about the actors.
		listErr = errors.New("unavailable")
		sweep("1", "90")
		listErr = nil
		sweep("0", "0")
	})
}

type listErrRuntime struct {
	*fakeRuntime
	err *error
}

func (r listErrRuntime) ListActiveRunners(ctx context.Context) (substrate.ClusterState, error) {
	if *r.err != nil {
		return substrate.ClusterState{}, *r.err
	}
	return r.fakeRuntime.ListActiveRunners(ctx)
}

// TestReapDeletesInParallel hangs some deletes until their context ends. The others must still
// succeed in the same sweep, and the steps after them must get time of their own.
func TestReapDeletesInParallel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hung, quick = 3, 20
		rt := &fakeRuntime{seed: "gs"}
		var inFlight, peak atomic.Int32
		rt.deleteCtxFn = func(ctx context.Context, name string) error {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			if name[:4] == "hung" {
				<-ctx.Done()
				return ctx.Err()
			}
			time.Sleep(time.Second)
			return nil
		}
		var want []string
		for i := range hung {
			rt.exitedList = append(rt.exitedList, substrate.ActorInfo{Name: fmt.Sprintf("hung-%d", i), Deleting: true})
		}
		for i := range quick {
			name := fmt.Sprintf("quick-%02d", i)
			rt.exitedList = append(rt.exitedList, substrate.ActorInfo{Name: name})
			want = append(want, name)
		}
		c := New(Config{MaxRunners: 4}, &fakeProvider{}, rt, nil, nil)
		// Deletes that failed before are part of the same batch.
		for _, name := range []string{"hung-retry", "quick-retry"} {
			c.runners[name] = &runnerRecord{state: stateDeleting}
		}
		want = append(want, "quick-retry")

		c.hasLevelDemand, c.levelAssignedJobs = true, 1
		start := time.Now()
		c.Reap(t.Context())
		if got := time.Since(start); got != reapStepTimeout {
			t.Errorf("sweep took %v, want one delete timeout", got)
		}
		slices.Sort(rt.deleted)
		if !slices.Equal(rt.deleted, want) {
			t.Errorf("deleted = %q, want %q", rt.deleted, want)
		}
		if got := peak.Load(); got != maxConcurrentDeletes {
			t.Errorf("peak = %d concurrent deletes, want %d", got, maxConcurrentDeletes)
		}
		if got := stateCounts(c); got[stateDeleting] != 1 || got[stateIdle] != 1 {
			t.Errorf("states = %v, want one pending delete and one new runner", got)
		}
	})
}

// TestReapRecyclesAfterSlowDelete covers the idle-runner steps, which must not inherit an expired
// context from the deletes.
func TestReapRecyclesAfterSlowDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &fakeRuntime{seed: "gs", sourceTag: "tag-1", trackActive: true}
		c := New(Config{MinRunners: 1, MaxRunners: 2}, &fakeProvider{}, rt, nil, nil)
		if err := c.HandleEvent(t.Context(), provider.Event{AssignedJobs: new(0)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		old := rt.spawned[0]
		rt.sourceTag = "tag-2"
		rt.exitedList = []substrate.ActorInfo{{Name: "hung", Deleting: true}}
		rt.deleteCtxFn = func(ctx context.Context, name string) error {
			if name == "hung" {
				<-ctx.Done()
			}
			return ctx.Err()
		}
		c.Reap(t.Context())
		if !slices.Equal(rt.deleted, []string{old}) || rt.spawnedCount() != 2 {
			t.Errorf("deleted = %q, spawned = %q; want %s recycled", rt.deleted, rt.spawned, old)
		}
	})
}

// TestReapCapsDeletePhaseUnderProductionDeadline ensures many hung delete batches cannot
// exhaust the sweep deadline and starve spawning.
func TestReapCapsDeletePhaseUnderProductionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const spawnTimeout = 60 * time.Second
		sweepTimeout := spawnTimeout + 60*time.Second
		rt := &fakeRuntime{seed: "gs"}
		var calls atomic.Int32
		rt.deleteCtxFn = func(ctx context.Context, _ string) error {
			calls.Add(1)
			<-ctx.Done()
			return ctx.Err()
		}
		for i := range 64 {
			rt.exitedList = append(rt.exitedList, substrate.ActorInfo{
				Name:     fmt.Sprintf("hung-%02d", i),
				UID:      fmt.Sprintf("uid-%02d", i),
				Deleting: true,
			})
		}
		c := New(Config{MaxRunners: 4, SpawnTimeout: spawnTimeout}, &fakeProvider{}, rt, nil, nil)
		c.hasLevelDemand, c.levelAssignedJobs = true, 1

		sweepCtx, cancel := context.WithTimeout(t.Context(), sweepTimeout)
		defer cancel()
		start := time.Now()
		c.Reap(sweepCtx)

		if got := time.Since(start); got != reapDeletesTimeout {
			t.Errorf("sweep took %v, want %v (capped delete phase)", got, reapDeletesTimeout)
		}
		// At t=reapDeletesTimeout the batch-2 per-call timer and batch cap fire at the same
		// instant, so a few extra goroutines may enter before ctx cancels, but never all 64.
		if got := calls.Load(); got < 2*maxConcurrentDeletes || got >= 64 {
			t.Errorf("delete attempts = %d, want in [%d, 64)", got, 2*maxConcurrentDeletes)
		}
		if sweepCtx.Err() != nil {
			t.Errorf("sweepCtx expired: %v", sweepCtx.Err())
		}
		if got := stateCounts(c); got[stateIdle] != 1 {
			t.Errorf("states = %v, want 1 spawned runner after capped deletes", got)
		}
	})
}
