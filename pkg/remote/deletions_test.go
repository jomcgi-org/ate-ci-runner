package remote

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func TestReapReportsAndRetriesStuckDeletions(t *testing.T) {
	const id = `{atespace="space",pool="pool",pool_namespace="ns",scale_set="remote"} `
	h := newHarness(t, nil)
	sweep := func(count, age string) {
		t.Helper()
		h.c.Reap(t.Context())
		for _, want := range []string{"ate_ci_runner_deleting_actors" + id + count, "ate_ci_runner_oldest_deletion_age_seconds" + id + age} {
			if body := h.metrics(); !strings.Contains(body, want+"\n") {
				t.Errorf("missing %q in:\n%s", want, body)
			}
		}
	}
	h.rt.set(func() {
		h.rt.deleteErr = errors.New("aborted")
		for _, name := range []string{"remote-stuck", "tag-refresh-stuck"} {
			h.rt.actors[name] = &substrate.ActorInfo{Name: name, UID: "u", Deleting: true}
		}
	})
	sweep("2", "0")
	h.advance(time.Minute)
	sweep("2", "60")
	h.rt.set(func() { h.rt.deleteErr = nil })
	sweep("0", "0") // the retry runs before the listing
	if actors, _, _ := h.rt.counts(); actors != 0 {
		t.Errorf("%d actors left", actors)
	}
}

// TestDeletesRunInParallel blocks every delete until all of them have started.
func TestDeletesRunInParallel(t *testing.T) {
	h := newHarness(t, nil)
	rt := &barrierRuntime{SessionRuntime: h.rt, arrived: make(chan struct{}), all: make(chan struct{})}
	h.c.rt = rt
	h.rt.set(func() {
		for _, name := range []string{"remote-a", "remote-b", "remote-c"} {
			h.rt.actors[name] = &substrate.ActorInfo{Name: name, UID: "u", Deleting: true}
		}
	})
	go func() {
		for range 3 {
			<-rt.arrived
		}
		close(rt.all)
	}()
	h.c.Reap(t.Context())
	if actors, _, _ := h.rt.counts(); actors != 0 {
		t.Errorf("%d actors left", actors)
	}
}

type barrierRuntime struct {
	SessionRuntime
	arrived, all chan struct{}
}

func (r *barrierRuntime) DeleteRunner(ctx context.Context, name, uid string) error {
	select {
	case r.arrived <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-r.all:
	case <-ctx.Done():
		return ctx.Err()
	}
	return r.SessionRuntime.DeleteRunner(ctx, name, uid)
}
