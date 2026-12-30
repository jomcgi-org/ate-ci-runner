package controller

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

type fakeProvider struct {
	mu      sync.Mutex
	minted  []string
	mintErr error
}

func (f *fakeProvider) Name() string                 { return "fake" }
func (f *fakeProvider) DefaultEgressHosts() []string { return nil }
func (f *fakeProvider) Run(context.Context, int, provider.Handler) error {
	return nil
}
func (f *fakeProvider) MintBootstrap(_ context.Context, runnerName string) (provider.Bootstrap, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mintErr != nil {
		return provider.Bootstrap{}, f.mintErr
	}
	f.minted = append(f.minted, runnerName)
	return provider.Bootstrap{RunnerName: runnerName, Command: []string{"/bin/true"}}, nil
}

type fakeRuntime struct {
	mu            sync.Mutex
	seed          string
	sourceTag     string
	seedErr       error
	tagCreateTime time.Time
	spawned       []string
	spawnedTags   map[string]string
	deleted       []string
	spawnErr      error
	deleteErr     error
	activeList    map[string]substrate.ActorInfo
	exitedList    []substrate.ActorInfo
	extActive     int
	busyPods      map[string]struct{}
	onSpawn       func(name string)
	spawnFn       func(name string) error                      // called without the lock; a non-nil error fails the spawn
	listFn        func() substrate.ClusterState                // called without the lock; replaces the default listing
	deleteFn      func(name string)                            // called without the lock, before the delete
	deleteCtxFn   func(ctx context.Context, name string) error // called without the lock; a non-nil error fails the delete
	trackActive   bool                                         // when true, SpawnRunner adds to activeList and DeleteRunner removes from activeList
}

func (r *fakeRuntime) ActiveSeed(context.Context) (substrate.SeedRef, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seedErr != nil {
		return substrate.SeedRef{}, r.seedErr
	}
	return substrate.SeedRef{
		TemplateName:  r.seed,
		SourceTag:     r.sourceTag,
		TagCreateTime: r.tagCreateTime,
	}, nil
}

func (r *fakeRuntime) SpawnRunner(_ context.Context, actorName string, seed substrate.SeedRef, _ provider.Bootstrap) (substrate.SpawnResult, error) {
	if r.onSpawn != nil {
		r.onSpawn(actorName)
	}
	if r.spawnFn != nil {
		if err := r.spawnFn(actorName); err != nil {
			return substrate.SpawnResult{}, err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.spawnErr != nil {
		return substrate.SpawnResult{}, r.spawnErr
	}
	r.spawned = append(r.spawned, actorName)
	if r.spawnedTags == nil {
		r.spawnedTags = make(map[string]string)
	}
	r.spawnedTags[actorName] = seed.SourceTag
	uid := "uid-" + actorName
	if r.trackActive {
		if r.activeList == nil {
			r.activeList = make(map[string]substrate.ActorInfo)
		}
		r.activeList[actorName] = substrate.ActorInfo{
			Name:       actorName,
			UID:        uid,
			SourceTag:  seed.SourceTag,
			CreateTime: time.Now(),
		}
	}
	return substrate.SpawnResult{UID: uid, Duration: 150 * time.Millisecond}, nil
}

func (r *fakeRuntime) DeleteRunner(ctx context.Context, actorName, _ string) error {
	if r.deleteFn != nil {
		r.deleteFn(actorName)
	}
	if r.deleteCtxFn != nil {
		if err := r.deleteCtxFn(ctx, actorName); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleteErr != nil {
		return r.deleteErr
	}
	r.deleted = append(r.deleted, actorName)
	if r.trackActive {
		delete(r.activeList, actorName)
	}
	return nil
}

func (r *fakeRuntime) ListActiveRunners(context.Context) (substrate.ClusterState, error) {
	if r.listFn != nil {
		return r.listFn(), nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	activeCopy := make(map[string]substrate.ActorInfo, len(r.activeList))
	for k, v := range r.activeList {
		activeCopy[k] = v
	}
	return substrate.ClusterState{
		Active:         activeCopy,
		Exited:         append([]substrate.ActorInfo(nil), r.exitedList...),
		ExternalActive: r.extActive,
		BusyWorkerPods: r.busyPods,
	}, nil
}

func TestControllerScaleUpCompletionAndDeleteRetry(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{seed: "ci-runner-gs-1"}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{
		MinRunners:       0,
		MaxRunners:       4,
		RunnersPerWorker: 2,
		ActorPrefix:      "ci-runner-",
	}, prov, rt, metrics, nil)

	assigned := 2
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
		t.Fatalf("HandleEvent scale up: %v", err)
	}
	if len(rt.spawned) != 2 {
		t.Fatalf("expected 2 spawned runners, got %d", len(rt.spawned))
	}

	// Simulate transient DeleteRunner failure: actor stays in stateDeleting and retries on Reap.
	done := rt.spawned[0]
	rt.deleteErr = errors.New("transient rpc error")
	assignedAfter := 1
	err := ctrl.HandleEvent(context.Background(), provider.Event{
		Completed:    []provider.JobCompleted{{RunnerName: done, JobID: "j1", Result: "succeeded"}},
		AssignedJobs: &assignedAfter,
	})
	if err == nil {
		t.Fatal("expected error surfaced when DeleteRunner fails")
	}

	rt.deleteErr = nil
	rt.activeList = map[string]substrate.ActorInfo{
		rt.spawned[1]: {Name: rt.spawned[1], UID: "uid-" + rt.spawned[1]},
	}
	ctrl.Reap(context.Background())
	if len(rt.deleted) != 1 || rt.deleted[0] != done {
		t.Fatalf("expected %s retried and deleted on Reap, got %v", done, rt.deleted)
	}
}

func TestControllerReapDoesNotKillInFlightCreatingActor(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{seed: "ci-runner-gs-1"}
	ctrl := New(Config{MaxRunners: 4, RunnersPerWorker: 2, ActorPrefix: "ci-runner-"}, prov, rt, nil, nil)

	// Simulate Reap running concurrently while SpawnRunner is mid-flight and actor is SUSPENDED.
	rt.onSpawn = func(name string) {
		rt.mu.Lock()
		rt.exitedList = []substrate.ActorInfo{{Name: name, UID: "uid-" + name, CreateTime: time.Now()}}
		rt.mu.Unlock()
		ctrl.Reap(context.Background())
	}

	if err := ctrl.HandleEvent(context.Background(), provider.Event{SpawnRequests: 1}); err != nil {
		t.Fatalf("spawn failed: %v", err)
	}
	if len(rt.deleted) != 0 {
		t.Fatalf("Reap must not delete in-flight creating actor, deleted=%v", rt.deleted)
	}
	if ctrl.activeCount() != 1 {
		t.Fatalf("in-flight actor must not be pruned by stale sweep, active=%d", ctrl.activeCount())
	}
}

func TestControllerReapAdoptsExistingActorsAndRetriesResourceExhausted(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:       "ci-runner-gs-1",
		spawnErr:   status.Error(codes.ResourceExhausted, "pool full"),
		activeList: map[string]substrate.ActorInfo{"ci-runner-adopted": {Name: "ci-runner-adopted", UID: "uid-adopted"}},
	}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{MaxRunners: 4, RunnersPerWorker: 2, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: 1}, prov, rt, metrics, nil)

	assigned := 2
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
		t.Fatalf("ResourceExhausted should return nil, got %v", err)
	}

	mfs, err := metrics.registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	var atCap, spawnErr float64
	for _, mf := range mfs {
		if mf.GetName() != "ate_ci_runner_spawns_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "result" {
					switch lp.GetValue() {
					case "at_capacity":
						atCap = m.GetCounter().GetValue()
					case "spawn_error":
						spawnErr = m.GetCounter().GetValue()
					}
				}
			}
		}
	}
	if atCap != 1 || spawnErr != 0 {
		t.Fatalf("ResourceExhausted should record at_capacity=1 spawn_error=0, got at_capacity=%v spawn_error=%v", atCap, spawnErr)
	}

	// Clear ResourceExhausted and run Reap: should adopt existing actor AND spawn the remaining 1.
	rt.spawnErr = nil
	ctrl.Reap(context.Background())
	if ctrl.activeCount() != 2 {
		t.Fatalf("expected 2 active (1 adopted + 1 retried spawn), got %d", ctrl.activeCount())
	}
}

func TestControllerPoolDemandIncludesExternalMaintenanceActors(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:      "ci-runner-gs-1",
		extActive: 1,
	}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{
		MinRunners:       0,
		MaxRunners:       4,
		RunnersPerWorker: 1,
		ActorPrefix:      "ci-runner-",
	}, prov, rt, metrics, nil)

	// With 0 PR runners and 1 active external actor (e.g. tagRefresh), pool demand must be 1
	// so HPA/KEDA scales up from 0 and never evicts the worker running maintenance.
	ctrl.Reap(context.Background())

	mfs, err := metrics.registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	gotActors := -1.0
	for _, mf := range mfs {
		if mf.GetName() != "ate_ci_runner_worker_pool_demand" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "source" && lp.GetValue() == "actors" {
					gotActors = m.GetGauge().GetValue()
				}
			}
		}
	}
	if gotActors != 1 {
		t.Fatalf("expected worker_pool_demand{source=actors}=1 for active external maintenance actor, got %v", gotActors)
	}
}

type fakePodProtector struct {
	mu    sync.Mutex
	calls []map[string]struct{}
}

func (f *fakePodProtector) ProtectBusyWorkers(_ context.Context, busyPods map[string]struct{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make(map[string]struct{}, len(busyPods))
	for k := range busyPods {
		cp[k] = struct{}{}
	}
	f.calls = append(f.calls, cp)
	return nil
}

func TestControllerReapProtectsBusyWorkerPods(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:      "ci-runner-gs-1",
		extActive: 1,
		busyPods: map[string]struct{}{
			"bazel-rbe-abc": {},
		},
	}
	prot := &fakePodProtector{}
	ctrl := New(Config{
		MinRunners:       0,
		MaxRunners:       4,
		RunnersPerWorker: 1,
		ActorPrefix:      "ci-runner-",
		PodProtector:     prot,
	}, prov, rt, NewMetrics("ns", "pool"), nil)

	ctrl.Reap(context.Background())

	if len(prot.calls) != 1 {
		t.Fatalf("expected 1 ProtectBusyWorkers call, got %d", len(prot.calls))
	}
	if _, ok := prot.calls[0]["bazel-rbe-abc"]; !ok {
		t.Fatalf("expected bazel-rbe-abc in protected pods, got %+v", prot.calls[0])
	}
}

func TestControllerWarmTagTimestampMetric(t *testing.T) {
	prov := &fakeProvider{}
	ts := time.Unix(1798013029, 0).UTC()
	rt := &fakeRuntime{
		seed:          "ci-runner-gs-1",
		tagCreateTime: ts,
	}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{
		MinRunners:       0,
		MaxRunners:       1,
		RunnersPerWorker: 1,
		ActorPrefix:      "ci-runner-",
	}, prov, rt, metrics, nil)

	ctrl.Reap(context.Background())

	mfs, err := metrics.registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	var got float64 = -1
	for _, mf := range mfs {
		if mf.GetName() != "ate_ci_runner_warm_tag_timestamp_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			got = m.GetGauge().GetValue()
		}
	}
	if got != float64(ts.Unix()) {
		t.Fatalf("expected warm_tag_timestamp_seconds=%d, got %v", ts.Unix(), got)
	}
}

func TestControllerYieldsCapacityToExternalActiveActor(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:      "ci-runner-gs-1",
		extActive: 1,
	}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{
		MinRunners:       0,
		MaxRunners:       2,
		RunnersPerWorker: 1,
		ActorPrefix:      "ci-runner-",
	}, prov, rt, metrics, nil)

	// Reap discovers 1 active external actor (e.g. tag-refresh).
	ctrl.Reap(context.Background())

	// Even with 2 queued jobs, controller yields 1 slot to the external actor
	// so tag-refresh is not starved behind a continuous PR backlog.
	assigned := 2
	if err := ctrl.HandleEvent(context.Background(), provider.Event{
		AssignedJobs: &assigned,
	}); err != nil {
		t.Fatalf("HandleEvent level demand: %v", err)
	}
	if len(rt.spawned) != 1 {
		t.Fatalf("expected 1 spawned runner while 1 external actor is active, got %d", len(rt.spawned))
	}

	// Once the external actor completes, Reap retries demand and spawns the 2nd runner.
	rt.mu.Lock()
	rt.extActive = 0
	rt.activeList = map[string]substrate.ActorInfo{
		rt.spawned[0]: {Name: rt.spawned[0], UID: "uid-" + rt.spawned[0]},
	}
	rt.mu.Unlock()
	ctrl.Reap(context.Background())

	if len(rt.spawned) != 2 {
		t.Fatalf("expected 2 spawned runners after external actor cleared, got %d", len(rt.spawned))
	}
}

func TestControllerCompletionIgnoresExcludedActors(t *testing.T) {
	for _, result := range []string{"succeeded", "cancelled"} {
		t.Run(result, func(t *testing.T) {
			rt := &fakeRuntime{}
			ctrl := New(Config{MaxRunners: 2, ActorPrefix: "ci-", ExcludeActorPrefix: "ci-remote-"}, &fakeProvider{}, rt, nil, nil)

			if err := ctrl.HandleEvent(context.Background(), provider.Event{Completed: []provider.JobCompleted{
				{JobID: "1", RunnerName: "ci-remote-0123456789", Result: result},
				{JobID: "2", RunnerName: "other-01234567", Result: result},
				{JobID: "3", RunnerName: "ci-01234567", Result: result},
			}}); err != nil {
				t.Fatalf("HandleEvent: %v", err)
			}
			if !slices.Equal(rt.deleted, []string{"ci-01234567"}) {
				t.Fatalf("deleted %v, want only the untracked CI runner", rt.deleted)
			}
			if len(ctrl.runners) != 0 {
				t.Fatalf("controller tracks actors it does not own: %v", ctrl.runners)
			}
		})
	}
}

func gatherCounter(t *testing.T, metrics *Metrics, name string) float64 {
	t.Helper()
	mfs, err := metrics.registry.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func TestControllerTransientSpawnRPCErrorsKeepSessionAliveAndRetryOnReap(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "grpc_deadline_exceeded", err: status.Error(codes.DeadlineExceeded, "resume actor timed out")},
		{name: "grpc_aborted", err: status.Error(codes.Aborted, "worker preempted")},
		{name: "local_context_deadline_exceeded", err: context.DeadlineExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prov := &fakeProvider{}
			var failedActor string
			rt := &fakeRuntime{
				seed:        "ci-runner-gs-1",
				spawnErr:    tc.err,
				trackActive: true,
				onSpawn: func(name string) {
					if failedActor == "" {
						failedActor = name
					}
				},
			}
			metrics := NewMetrics("ns", "pool")
			ctrl := New(Config{
				MinRunners:          0,
				MaxRunners:          4,
				RunnersPerWorker:    1,
				MaxConcurrentSpawns: 1,
				ActorPrefix:         "ci-runner-",
			}, prov, rt, metrics, nil)

			assigned := 2
			if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
				t.Fatalf("transient spawn error %v should keep session alive (return nil), got %v", tc.err, err)
			}
			if ctrl.activeCount() != 0 {
				t.Fatalf("expected 0 active runners after failed spawn, got %d", ctrl.activeCount())
			}
			if failedActor == "" {
				t.Fatal("expected SpawnRunner to be attempted")
			}

			// Simulate rollback delete timing out so the failed actor is still visible on cluster.
			// Reap must delete it (never adopt it as busy) and retry level demand to spawn 2 healthy runners.
			rt.mu.Lock()
			rt.activeList = map[string]substrate.ActorInfo{
				failedActor: {Name: failedActor, UID: "uid-" + failedActor},
			}
			rt.spawnErr = nil
			rt.mu.Unlock()

			ctrl.Reap(context.Background())

			if len(rt.deleted) != 1 || rt.deleted[0] != failedActor {
				t.Fatalf("expected failed spawn actor %s cleaned up on Reap, deleted=%v", failedActor, rt.deleted)
			}
			if len(rt.spawned) != 2 || ctrl.activeCount() != 2 {
				t.Fatalf("expected 2 healthy runners spawned on Reap retry, spawned=%d active=%d", len(rt.spawned), ctrl.activeCount())
			}
		})
	}
}

func TestControllerTransientDeleteRPCErrorsKeepSessionAliveAndRetryOnReap(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "grpc_deadline_exceeded", err: status.Error(codes.DeadlineExceeded, "delete actor timed out")},
		{name: "grpc_aborted", err: status.Error(codes.Aborted, "delete conflict")},
		{name: "grpc_resource_exhausted", err: status.Error(codes.ResourceExhausted, "rate limited")},
		{name: "local_context_deadline_exceeded", err: context.DeadlineExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prov := &fakeProvider{}
			rt := &fakeRuntime{
				seed:        "ci-runner-gs-1",
				trackActive: true,
			}
			ctrl := New(Config{
				MinRunners:       1,
				MaxRunners:       4,
				RunnersPerWorker: 1,
				ActorPrefix:      "ci-runner-",
			}, prov, rt, NewMetrics("ns", "pool"), nil)

			assigned := 1
			if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
				t.Fatalf("initial scale up: %v", err)
			}
			trackedDone := rt.spawned[0]
			unadoptedDone := "ci-runner-unadopted"

			rt.mu.Lock()
			rt.deleteErr = tc.err
			rt.mu.Unlock()

			assignedAfter := 0
			err := ctrl.HandleEvent(context.Background(), provider.Event{
				Completed: []provider.JobCompleted{
					{RunnerName: trackedDone, JobID: "j1", Result: "succeeded"},
					{RunnerName: unadoptedDone, JobID: "j2", Result: "succeeded"},
				},
				AssignedJobs: &assignedAfter,
			})
			if err != nil {
				t.Fatalf("transient delete error %v should keep session alive (return nil), got %v", tc.err, err)
			}

			// Clear deleteErr and verify Reap retries deletion of both tracked and unadopted actors.
			rt.mu.Lock()
			rt.deleteErr = nil
			rt.mu.Unlock()
			ctrl.Reap(context.Background())

			deletedSet := make(map[string]bool, len(rt.deleted))
			for _, name := range rt.deleted {
				deletedSet[name] = true
			}
			if !deletedSet[trackedDone] || !deletedSet[unadoptedDone] {
				t.Fatalf("expected both %s and %s retried on Reap, deleted=%v", trackedDone, unadoptedDone, rt.deleted)
			}
		})
	}
}

func TestControllerFatalErrorsStillBubbleUp(t *testing.T) {
	t.Run("spawn_auth_and_config_errors", func(t *testing.T) {
		for _, fatalErr := range []error{
			status.Error(codes.PermissionDenied, "forbidden"),
			status.Error(codes.Unauthenticated, "invalid token"),
			status.Error(codes.InvalidArgument, "bad actor spec"),
		} {
			ctrl := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{}, &fakeRuntime{
				seed:     "ci-runner-gs-1",
				spawnErr: fatalErr,
			}, nil, nil)
			assigned := 1
			if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err == nil {
				t.Fatalf("expected fatal spawn error %v to bubble up", fatalErr)
			}
		}
	})

	t.Run("delete_permission_denied", func(t *testing.T) {
		rt := &fakeRuntime{seed: "ci-runner-gs-1"}
		ctrl := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{}, rt, nil, nil)
		assigned := 1
		if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
			t.Fatal(err)
		}
		rt.deleteErr = status.Error(codes.PermissionDenied, "denied")
		zero := 0
		if err := ctrl.HandleEvent(context.Background(), provider.Event{
			Completed:    []provider.JobCompleted{{RunnerName: rt.spawned[0], JobID: "j1", Result: "succeeded"}},
			AssignedJobs: &zero,
		}); err == nil {
			t.Fatal("expected PermissionDenied on delete to bubble up")
		}
	})

	t.Run("active_seed_and_bootstrap_errors", func(t *testing.T) {
		assigned := 1
		ctrlNoSeed := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{}, &fakeRuntime{
			seedErr: errors.New("no ready actor template"),
		}, nil, nil)
		if err := ctrlNoSeed.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err == nil {
			t.Fatal("expected ActiveSeed error to bubble up")
		}

		ctrlAuthErr := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{
			mintErr: errors.New("401 Unauthorized"),
		}, &fakeRuntime{seed: "ci-runner-gs-1"}, nil, nil)
		if err := ctrlAuthErr.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err == nil {
			t.Fatal("expected MintBootstrap auth error to bubble up")
		}
	})

	t.Run("parent_context_canceled_not_swallowed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ctrl := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{}, &fakeRuntime{
			seed:     "ci-runner-gs-1",
			spawnErr: status.Error(codes.DeadlineExceeded, "canceled"),
		}, nil, nil)
		assigned := 1
		if err := ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: &assigned}); err == nil {
			t.Fatal("expected error when parent context is already canceled")
		}
	})

	t.Run("edge_spawn_still_returns_timeout_error", func(t *testing.T) {
		ctrl := New(Config{MaxRunners: 2, ActorPrefix: "ci-runner-"}, &fakeProvider{}, &fakeRuntime{
			seed:     "ci-runner-gs-1",
			spawnErr: status.Error(codes.DeadlineExceeded, "resume timeout"),
		}, nil, nil)
		if err := ctrl.HandleEvent(context.Background(), provider.Event{SpawnRequests: 1}); err == nil {
			t.Fatal("expected edge-triggered spawn to return DeadlineExceeded to caller")
		}
	})
}

func TestControllerLazilyRecyclesStaleIdleWarmRunnersOneAtATime(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:        "bazel-rbe-gs-1",
		sourceTag:   "bazel-rbe-t-4-aaaa-1",
		trackActive: true,
	}
	metrics := NewMetrics("ns", "pool")
	ctrl := New(Config{
		MinRunners:       2,
		MaxRunners:       7,
		RunnersPerWorker: 1,
		ActorPrefix:      "gh-bazel-",
	}, prov, rt, metrics, nil)

	// Start with 2 pre-warmed idle standby runners on gen=4.
	zero := 0
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &zero}); err != nil {
		t.Fatalf("initial warm standby spawn: %v", err)
	}
	if len(rt.spawned) != 2 {
		t.Fatalf("expected 2 initial warm runners, got %d", len(rt.spawned))
	}
	r1, r2 := rt.spawned[0], rt.spawned[1]
	// Give deterministic creation ordering so r1 is strictly older than r2.
	ctrl.mu.Lock()
	ctrl.runners[r1].createdAt = time.Now().Add(-2 * time.Minute)
	ctrl.runners[r2].createdAt = time.Now().Add(-1 * time.Minute)
	ctrl.mu.Unlock()

	// Promote gen=5 warm tag.
	rt.mu.Lock()
	rt.sourceTag = "bazel-rbe-t-5-bbbb-2"
	rt.mu.Unlock()

	// Sweep 1: recycle ONLY the oldest stale idle runner (r1) and immediately replenish on gen=5.
	ctrl.Reap(context.Background())

	if len(rt.deleted) != 1 || rt.deleted[0] != r1 {
		t.Fatalf("sweep 1: expected only oldest stale runner %s deleted, got %v", r1, rt.deleted)
	}
	if ctrl.activeCount() != 2 || len(rt.spawned) != 3 {
		t.Fatalf("sweep 1: expected warm capacity preserved at 2 (3 total spawns), active=%d spawned=%d", ctrl.activeCount(), len(rt.spawned))
	}
	r3 := rt.spawned[2]
	if rt.spawnedTags[r3] != "bazel-rbe-t-5-bbbb-2" {
		t.Fatalf("sweep 1: expected replacement %s on gen=5, got %q", r3, rt.spawnedTags[r3])
	}
	if got := gatherCounter(t, metrics, "ate_ci_runner_recycled_actors_total"); got != 1 {
		t.Fatalf("sweep 1: expected recycled_actors_total=1, got %v", got)
	}

	// Sweep 2: recycle the second stale idle runner (r2) and replenish on gen=5.
	ctrl.Reap(context.Background())

	if len(rt.deleted) != 2 || rt.deleted[1] != r2 {
		t.Fatalf("sweep 2: expected second stale runner %s deleted, got %v", r2, rt.deleted)
	}
	if ctrl.activeCount() != 2 || len(rt.spawned) != 4 {
		t.Fatalf("sweep 2: expected warm capacity preserved at 2 (4 total spawns), active=%d spawned=%d", ctrl.activeCount(), len(rt.spawned))
	}
	r4 := rt.spawned[3]
	if rt.spawnedTags[r4] != "bazel-rbe-t-5-bbbb-2" {
		t.Fatalf("sweep 2: expected replacement %s on gen=5, got %q", r4, rt.spawnedTags[r4])
	}
	if got := gatherCounter(t, metrics, "ate_ci_runner_recycled_actors_total"); got != 2 {
		t.Fatalf("sweep 2: expected recycled_actors_total=2, got %v", got)
	}

	// Sweep 3: both idle runners are on gen=5 — no further churn.
	ctrl.Reap(context.Background())
	if len(rt.deleted) != 2 || len(rt.spawned) != 4 {
		t.Fatalf("sweep 3: expected no churn once all idle runners match gen=5, deleted=%v spawned=%v", rt.deleted, rt.spawned)
	}
}

func TestControllerRecycleProtectsBusyPendingBindAndAdoptedRunners(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:        "bazel-rbe-gs-1",
		sourceTag:   "bazel-rbe-t-4-aaaa-1",
		trackActive: true,
	}
	ctrl := New(Config{
		MinRunners:       2,
		MaxRunners:       6,
		RunnersPerWorker: 1,
		ActorPrefix:      "gh-bazel-",
	}, prov, rt, NewMetrics("ns", "pool"), nil)

	// Start with 2 idle warm runners on gen=4 and 1 adopted runner (from prior controller pod).
	zero := 0
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &zero}); err != nil {
		t.Fatal(err)
	}
	r1, r2 := rt.spawned[0], rt.spawned[1]
	rt.mu.Lock()
	rt.activeList["gh-bazel-adopted"] = substrate.ActorInfo{
		Name:       "gh-bazel-adopted",
		UID:        "uid-adopted",
		SourceTag:  "bazel-rbe-t-3-old",
		CreateTime: time.Now().Add(-5 * time.Minute),
	}
	rt.mu.Unlock()
	// Adopt gh-bazel-adopted before promoting gen=5.
	ctrl.Reap(context.Background())

	// Promote gen=5.
	rt.mu.Lock()
	rt.sourceTag = "bazel-rbe-t-5-bbbb-2"
	rt.mu.Unlock()

	// 1. Acquire 2 jobs before JobStarted arrives (only 1 adopted runner is stateBusy < 2 assigned).
	// Must NOT recycle idle standbys while jobs are waiting to bind.
	assigned := 2
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
		t.Fatal(err)
	}
	ctrl.Reap(context.Background())
	if len(rt.deleted) != 0 {
		t.Fatalf("expected no recycling while acquired jobs await JobStarted, deleted=%v", rt.deleted)
	}

	// 2. Both jobs start on r1 and r2 (both busy), while the newer runners are on gen=5.
	// Neither r1, r2, nor gh-bazel-adopted may be killed!
	if err := ctrl.HandleEvent(context.Background(), provider.Event{
		Started: []provider.JobStarted{
			{RunnerName: r1, JobID: "j1"},
			{RunnerName: r2, JobID: "j2"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ctrl.Reap(context.Background())
	if len(rt.deleted) != 0 {
		t.Fatalf("expected busy and adopted runners never recycled, deleted=%v", rt.deleted)
	}
}

func TestControllerRecycleRespectsCapacityAndDeleteFailures(t *testing.T) {
	t.Run("skips_when_demand_unsatisfied", func(t *testing.T) {
		rt := &fakeRuntime{
			seed:        "bazel-rbe-gs-1",
			sourceTag:   "bazel-rbe-t-4-aaaa-1",
			trackActive: true,
		}
		ctrl := New(Config{MinRunners: 2, MaxRunners: 4, ActorPrefix: "gh-bazel-", MaxConcurrentSpawns: 1}, &fakeProvider{}, rt, nil, nil)
		// Spawn 1 runner, then simulate 2nd runner hitting ResourceExhausted so current(1) < desired(2).
		calls := 0
		rt.onSpawn = func(string) {
			calls++
			if calls == 2 {
				rt.mu.Lock()
				rt.spawnErr = status.Error(codes.ResourceExhausted, "pool full")
				rt.mu.Unlock()
			}
		}
		zero := 0
		if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &zero}); err != nil {
			t.Fatal(err)
		}
		if ctrl.activeCount() != 1 {
			t.Fatalf("expected 1 active runner, got %d", ctrl.activeCount())
		}
		staleRunner := rt.spawned[0]

		// Promote gen=5 and clear ResourceExhausted.
		// Sweep 1 must replenish the missing slot on gen=5 WITHOUT deleting the sole warm runner first.
		rt.mu.Lock()
		rt.onSpawn = nil
		rt.spawnErr = nil
		rt.sourceTag = "bazel-rbe-t-5-bbbb-2"
		rt.mu.Unlock()

		ctrl.Reap(context.Background())
		if len(rt.deleted) != 0 {
			t.Fatalf("sweep 1 must not delete sole warm runner while capacity is below minRunners, deleted=%v", rt.deleted)
		}
		if ctrl.activeCount() != 2 {
			t.Fatalf("sweep 1 should replenish missing runner to 2, got %d", ctrl.activeCount())
		}

		// Sweep 2: now at full capacity (2), recycle staleRunner and replenish on gen=5.
		ctrl.Reap(context.Background())
		if len(rt.deleted) != 1 || rt.deleted[0] != staleRunner {
			t.Fatalf("sweep 2 expected %s recycled, deleted=%v", staleRunner, rt.deleted)
		}
		if ctrl.activeCount() != 2 {
			t.Fatalf("sweep 2 expected active=2, got %d", ctrl.activeCount())
		}
	})

	t.Run("skips_when_external_actor_blocks_replenishment", func(t *testing.T) {
		rt := &fakeRuntime{
			seed:        "bazel-rbe-gs-1",
			sourceTag:   "bazel-rbe-t-4-aaaa-1",
			trackActive: true,
		}
		ctrl := New(Config{MinRunners: 1, MaxRunners: 1, ActorPrefix: "gh-bazel-"}, &fakeProvider{}, rt, nil, nil)
		zero := 0
		if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &zero}); err != nil {
			t.Fatal(err)
		}

		// Maintenance actor occupies the only slot while gen=5 is promoted. Reap would yield
		// the runner to it, so call the recycler directly.
		ctrl.mu.Lock()
		ctrl.externalActive = 1
		ctrl.mu.Unlock()

		ctrl.recycleStaleIdleRunner(context.Background(), "bazel-rbe-t-5-bbbb-2")
		if len(rt.deleted) != 0 {
			t.Fatalf("must not recycle sole warm runner while external actor prevents replenishment, deleted=%v", rt.deleted)
		}
	})

	t.Run("delete_failure_retries_and_blocks_second_recycle", func(t *testing.T) {
		rt := &fakeRuntime{
			seed:        "bazel-rbe-gs-1",
			sourceTag:   "bazel-rbe-t-4-aaaa-1",
			trackActive: true,
		}
		ctrl := New(Config{MinRunners: 2, MaxRunners: 4, ActorPrefix: "gh-bazel-"}, &fakeProvider{}, rt, nil, nil)
		zero := 0
		if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &zero}); err != nil {
			t.Fatal(err)
		}
		r1, r2 := rt.spawned[0], rt.spawned[1]
		ctrl.mu.Lock()
		ctrl.runners[r1].createdAt = time.Now().Add(-2 * time.Minute)
		ctrl.runners[r2].createdAt = time.Now().Add(-1 * time.Minute)
		ctrl.mu.Unlock()

		rt.mu.Lock()
		rt.sourceTag = "bazel-rbe-t-5-bbbb-2"
		rt.deleteErr = status.Error(codes.DeadlineExceeded, "delete timeout")
		rt.mu.Unlock()

		// Sweep 1: marks r1 stateDeleting; delete fails; replenishes r3 on gen=5.
		ctrl.Reap(context.Background())
		if len(rt.deleted) != 0 {
			t.Fatalf("expected 0 completed deletes on timeout, got %v", rt.deleted)
		}
		// Sweep 2: delete still failing — r2 must NOT be touched while r1 is still stateDeleting.
		ctrl.Reap(context.Background())
		ctrl.mu.Lock()
		r2State := ctrl.runners[r2].state
		ctrl.mu.Unlock()
		if r2State != stateIdle {
			t.Fatalf("expected r2 to stay stateIdle while r1 delete is still pending, got state=%v", r2State)
		}

		// Sweep 3: delete succeeds for r1, then r2 is recycled on the same sweep.
		rt.mu.Lock()
		rt.deleteErr = nil
		rt.mu.Unlock()
		ctrl.Reap(context.Background())
		if len(rt.deleted) != 2 || rt.deleted[0] != r1 || rt.deleted[1] != r2 {
			t.Fatalf("expected r1 retried then r2 recycled, got %v", rt.deleted)
		}
	})
}

func TestControllerYieldsIdleRunnerToExternalActor(t *testing.T) {
	now := time.Now()
	rec := func(state runnerState, age time.Duration) *runnerRecord {
		return &runnerRecord{state: state, sourceTag: "t-old", createdAt: now.Add(-age)}
	}
	edge := func(age time.Duration) *runnerRecord {
		r := rec(stateIdle, age)
		r.edgeDriven = true
		return r
	}
	tests := []struct {
		name     string
		runners  map[string]*runnerRecord
		max      int
		external int
		assigned int
		noDemand bool
		want     string // evicted runner; empty = none
	}{
		{
			name: "evicts the oldest idle runner",
			runners: map[string]*runnerRecord{
				"r-busy": rec(stateBusy, 9*time.Minute), "r-a": rec(stateIdle, time.Minute),
				"r-b": rec(stateIdle, 3*time.Minute), "r-c": rec(stateIdle, 2*time.Minute),
			},
			max: 4, external: 1, assigned: 1, want: "r-b",
		},
		{
			name:    "breaks age ties by name",
			runners: map[string]*runnerRecord{"r-b": rec(stateIdle, time.Minute), "r-a": rec(stateIdle, time.Minute)},
			max:     2, external: 1, want: "r-a",
		},
		{
			name:    "skips an older edge-driven runner",
			runners: map[string]*runnerRecord{"r-edge": edge(5 * time.Minute), "r-level": rec(stateIdle, time.Minute)},
			max:     2, external: 1, want: "r-level",
		},
		{
			name:    "never evicts edge-driven runners",
			runners: map[string]*runnerRecord{"r-1": edge(2 * time.Minute), "r-2": edge(time.Minute)},
			max:     2, external: 1,
		},
		{
			name:    "never evicts busy runners",
			runners: map[string]*runnerRecord{"r-1": rec(stateBusy, 2*time.Minute), "r-2": rec(stateBusy, time.Minute)},
			max:     2, external: 1, assigned: 2,
		},
		{
			name:    "waits for a runner in creation",
			runners: map[string]*runnerRecord{"r-1": rec(stateIdle, 2*time.Minute), "r-2": rec(stateCreating, time.Minute)},
			max:     2, external: 1,
		},
		{
			name:    "waits for a pending delete",
			runners: map[string]*runnerRecord{"r-1": rec(stateIdle, 2*time.Minute), "r-2": rec(stateIdle, time.Minute), "r-3": rec(stateDeleting, time.Minute)},
			max:     2, external: 1,
		},
		{
			name:    "waits for assigned jobs to start",
			runners: map[string]*runnerRecord{"r-1": rec(stateBusy, 2*time.Minute), "r-2": rec(stateIdle, time.Minute)},
			max:     2, external: 1, assigned: 2,
		},
		{
			name:    "keeps runners within the effective maximum",
			runners: map[string]*runnerRecord{"r-1": rec(stateIdle, 2*time.Minute), "r-2": rec(stateIdle, time.Minute)},
			max:     3, external: 1,
		},
		{
			name:    "keeps runners without an external actor",
			runners: map[string]*runnerRecord{"r-1": rec(stateIdle, 2*time.Minute), "r-2": rec(stateIdle, time.Minute)},
			max:     1,
		},
		{
			name:    "keeps runners without level demand",
			runners: map[string]*runnerRecord{"r-1": rec(stateIdle, 2*time.Minute), "r-2": rec(stateIdle, time.Minute)},
			max:     2, external: 1, noDemand: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt := &fakeRuntime{}
			ctrl := New(Config{MaxRunners: tc.max, ActorPrefix: "r-"}, &fakeProvider{}, rt, nil, nil)
			ctrl.runners = maps.Clone(tc.runners)
			ctrl.externalActive = tc.external
			ctrl.levelAssignedJobs = tc.assigned
			ctrl.hasLevelDemand = !tc.noDemand

			if got := ctrl.yieldIdleRunnerForExternal(t.Context()); got != (tc.want != "") {
				t.Errorf("yielded = %v, want eviction %q", got, tc.want)
			}
			wantRunners := maps.Clone(tc.runners)
			if tc.want == "" {
				if len(rt.deleted) != 0 {
					t.Errorf("deleted = %v, want none", rt.deleted)
				}
			} else {
				delete(wantRunners, tc.want)
				if len(rt.deleted) != 1 || rt.deleted[0] != tc.want {
					t.Errorf("deleted = %v, want [%s]", rt.deleted, tc.want)
				}
			}
			if !maps.Equal(ctrl.runners, wantRunners) {
				t.Errorf("tracked runners = %v, want %v", ctrl.runners, wantRunners)
			}
		})
	}
}

// newIdleStandbys returns a controller whose min = max runners are all idle, oldest first.
func newIdleStandbys(t *testing.T, rt *fakeRuntime, metrics *Metrics, n int) (*Controller, []string) {
	t.Helper()
	ctrl := New(Config{MinRunners: n, MaxRunners: n, ActorPrefix: "r-"}, &fakeProvider{}, rt, metrics, nil)
	zero := 0
	if err := ctrl.HandleEvent(t.Context(), provider.Event{AssignedJobs: &zero}); err != nil {
		t.Fatal(err)
	}
	names := append([]string(nil), rt.spawned...)
	if len(names) != n {
		t.Fatalf("spawned %d standbys, want %d", len(names), n)
	}
	for i, name := range names {
		ctrl.runners[name].createdAt = time.Now().Add(time.Duration(i-n) * time.Minute)
	}
	return ctrl, names
}

func TestControllerReapYieldsThenRefillsWithoutDoubleChurn(t *testing.T) {
	rt := &fakeRuntime{seed: "gs-1", sourceTag: "t-1", trackActive: true}
	metrics := NewMetrics("ns", "pool")
	ctrl, names := newIdleStandbys(t, rt, metrics, 3)

	// A maintenance actor waits for a slot while all standbys are also stale.
	rt.extActive = 1
	rt.sourceTag = "t-2"
	ctrl.Reap(t.Context())
	if len(rt.deleted) != 1 || rt.deleted[0] != names[0] {
		t.Fatalf("deleted = %v, want only the oldest standby %s", rt.deleted, names[0])
	}
	if ctrl.activeCount() != 2 || len(rt.spawned) != 3 {
		t.Fatalf("active=%d spawned=%d, want the yielded slot to stay free", ctrl.activeCount(), len(rt.spawned))
	}
	if got := gatherCounter(t, metrics, "ate_ci_runner_recycled_actors_total"); got != 0 {
		t.Fatalf("recycled_actors_total = %v, want 0", got)
	}

	// The slot is free, so later sweeps yield nothing more. Fresh standbys rule out recycling.
	rt.sourceTag = "t-1"
	ctrl.Reap(t.Context())
	if len(rt.deleted) != 1 {
		t.Fatalf("second sweep deleted more runners: %v", rt.deleted)
	}

	// The slot is refilled once the external actor is gone.
	rt.extActive = 0
	ctrl.Reap(t.Context())
	if ctrl.activeCount() != 3 {
		t.Fatalf("active = %d after the external actor exited, want 3", ctrl.activeCount())
	}
}

func TestControllerYieldDeleteFailureRetriesOnReap(t *testing.T) {
	rt := &fakeRuntime{seed: "gs-1", sourceTag: "t-1", trackActive: true}
	ctrl, names := newIdleStandbys(t, rt, nil, 3)
	rt.extActive = 1
	rt.deleteErr = status.Error(codes.DeadlineExceeded, "delete timeout")

	for sweep := range 2 {
		ctrl.Reap(t.Context())
		want := map[runnerState]int{stateDeleting: 1, stateIdle: 2}
		if got := stateCounts(ctrl); !maps.Equal(got, want) {
			t.Fatalf("sweep %d: states = %v, want %v", sweep, got, want)
		}
		if ctrl.runners[names[0]].state != stateDeleting {
			t.Fatalf("sweep %d: oldest standby is not in stateDeleting", sweep)
		}
	}

	rt.deleteErr = nil
	ctrl.Reap(t.Context())
	if len(rt.deleted) != 1 || rt.deleted[0] != names[0] || ctrl.activeCount() != 2 {
		t.Fatalf("deleted=%v active=%d, want only %s deleted", rt.deleted, ctrl.activeCount(), names[0])
	}
}

func (r *fakeRuntime) spawnedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.spawned)
}

// stateCounts returns the number of tracked runners in each state.
func stateCounts(c *Controller) map[runnerState]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	counts := make(map[runnerState]int)
	for _, rec := range c.runners {
		counts[rec.state]++
	}
	return counts
}

const testWait = 5 * time.Second

func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testWait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func TestControllerConcurrentReapDoesNotOverSpawn(t *testing.T) {
	entered := make(chan string, 20)
	gate := make(chan struct{})
	rt := &fakeRuntime{seed: "ci-runner-gs-1", trackActive: true}
	rt.onSpawn = func(name string) {
		entered <- name
		<-gate
	}
	ctrl := New(Config{MinRunners: 0, MaxRunners: 10, ActorPrefix: "ci-runner-"}, &fakeProvider{}, rt, nil, nil)
	ctx := context.Background()

	reconciled := make(chan error, 1)
	go func() { reconciled <- ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: new(5)}) }()
	recvWithin(t, entered, "first spawn")

	// Sweep while the scale-up is blocked in SpawnRunner. The sweep must see all 5 slots as
	// taken. The timeout only bounds a regression, in which Reap blocks in its own spawns.
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		ctrl.Reap(ctx)
	}()
	select {
	case <-reaped:
	case <-time.After(250 * time.Millisecond):
	}
	if got := ctrl.activeCount(); got != 5 {
		t.Errorf("expected 5 reserved runners during the scale-up, got %d", got)
	}

	close(gate)
	if err := recvWithin(t, reconciled, "HandleEvent"); err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	recvWithin(t, reaped, "Reap")
	if got := rt.spawnedCount(); got != 5 {
		t.Fatalf("expected exactly 5 spawned runners for 5 jobs, got %d", got)
	}
	if got := stateCounts(ctrl); got[stateIdle] != 5 || len(got) != 1 {
		t.Fatalf("expected 5 idle runners, got states %v", got)
	}
}

func TestControllerBoundsConcurrentSpawns(t *testing.T) {
	for _, tc := range []struct {
		name string
		ev   provider.Event
	}{
		{"level", provider.Event{AssignedJobs: new(6)}},
		{"edge", provider.Event{SpawnRequests: 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inFlight, peak atomic.Int32
			entered := make(chan struct{}, 6)
			gate := make(chan struct{})
			rt := &fakeRuntime{seed: "ci-runner-gs-1"}
			rt.onSpawn = func(string) {
				n := inFlight.Add(1)
				defer inFlight.Add(-1)
				for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
				}
				entered <- struct{}{}
				<-gate
			}
			ctrl := New(Config{MaxRunners: 10, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: 3}, &fakeProvider{}, rt, nil, nil)

			done := make(chan error, 1)
			go func() { done <- ctrl.HandleEvent(context.Background(), tc.ev) }()
			for range 3 {
				recvWithin(t, entered, "3 concurrent spawns")
			}
			if got := stateCounts(ctrl)[stateCreating]; got != 6 {
				t.Errorf("expected all 6 slots reserved up front, got %d", got)
			}
			select {
			case <-entered:
				t.Error("a 4th spawn started while 3 were in flight")
			case <-time.After(50 * time.Millisecond):
			}
			close(gate)

			if err := recvWithin(t, done, "HandleEvent"); err != nil {
				t.Fatalf("HandleEvent: %v", err)
			}
			if got := peak.Load(); got != 3 {
				t.Errorf("expected peak concurrency 3, got %d", got)
			}
			if got := stateCounts(ctrl); rt.spawnedCount() != 6 || got[stateIdle] != 6 {
				t.Errorf("expected 6 idle runners, spawned=%d states=%v", rt.spawnedCount(), got)
			}
		})
	}
}

func TestNewDefaultsMaxConcurrentSpawns(t *testing.T) {
	for in, want := range map[int]int{-1: DefaultMaxConcurrentSpawns, 0: DefaultMaxConcurrentSpawns, 7: 7} {
		if got := New(Config{MaxConcurrentSpawns: in}, &fakeProvider{}, &fakeRuntime{}, nil, nil).maxConcurrentSpawns; got != want {
			t.Errorf("MaxConcurrentSpawns %d: got %d, want %d", in, got, want)
		}
	}
}

func TestControllerSpawnFailureReleasesUnstartedReservations(t *testing.T) {
	exhausted := status.Error(codes.ResourceExhausted, "pool full")
	deadline := status.Error(codes.DeadlineExceeded, "resume actor timed out")
	denied := status.Error(codes.PermissionDenied, "forbidden")

	for _, tc := range []struct {
		name         string
		edge         bool
		first        error // returned while the second spawn is in flight
		second       error // returned after the first failure was handled
		wantErr      error
		wantDeleting int
	}{
		{name: "resource_exhausted", first: exhausted},
		{name: "at_capacity", first: provider.ErrAtCapacity},
		{name: "transient_timeout", first: deadline, wantDeleting: 1},
		{name: "fatal", first: denied, wantErr: denied},
		{name: "fatal_after_retryable", first: exhausted, second: denied, wantErr: denied},
		{name: "edge_resource_exhausted", edge: true, first: exhausted, wantErr: exhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			secondEntered := make(chan struct{})
			gate := make(chan struct{})
			rt := &fakeRuntime{seed: "ci-runner-gs-1", trackActive: true}
			rt.spawnFn = func(string) error {
				switch calls.Add(1) {
				case 1:
					<-secondEntered
					return tc.first
				case 2:
					close(secondEntered)
					<-gate
					return tc.second
				default:
					return nil
				}
			}
			ctrl := New(Config{MaxRunners: 10, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: 2}, &fakeProvider{}, rt, nil, nil)
			ev := provider.Event{AssignedJobs: new(6)}
			if tc.edge {
				ev = provider.Event{SpawnRequests: 6}
			}
			done := make(chan error, 1)
			go func() { done <- ctrl.HandleEvent(context.Background(), ev) }()

			// The 4 unstarted slots are released at once, not when the slow spawn returns.
			for deadline := time.Now().Add(testWait); ; time.Sleep(time.Millisecond) {
				got := stateCounts(ctrl)
				if calls.Load() == 2 && got[stateCreating] == 1 && got[stateDeleting] == tc.wantDeleting {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("expected only the in-flight reservation to remain, got states %v", got)
				}
			}
			wantSeries(t, ctrl.metrics, `ate_ci_runner_actors_active{atespace="ci-runners",pool="ci-runners",pool_namespace="substrate-ci-runners",scale_set="default"} 1`)
			close(gate)

			if err := recvWithin(t, done, "HandleEvent"); !errors.Is(err, tc.wantErr) {
				t.Fatalf("got error %v, want %v", err, tc.wantErr)
			}
			if got := calls.Load(); got != 2 {
				t.Errorf("expected no spawn after the first failure, got %d calls", got)
			}
			wantIdle := 1
			if tc.second != nil {
				wantIdle = 0
			}
			got := stateCounts(ctrl)
			if got[stateCreating] != 0 || got[stateIdle] != wantIdle || got[stateDeleting] != tc.wantDeleting {
				t.Errorf("unexpected states after the scale-up: %v", got)
			}
			if tc.edge {
				return
			}
			// The released slots are free again: the next sweep satisfies the demand.
			ctrl.Reap(context.Background())
			if got := stateCounts(ctrl); got[stateIdle] != 6 || len(got) != 1 {
				t.Errorf("expected Reap to fill demand to 6 idle runners, got states %v", got)
			}
		})
	}
}

// TestControllerReapIgnoresStaleListingOfStartedRunner finishes a spawn after the sweep listed
// the cluster, so the listing still shows the runner as SUSPENDED or does not show it at all.
func TestControllerReapIgnoresStaleListingOfStartedRunner(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exited bool
	}{
		{"listed_as_suspended", true},
		{"absent_from_listing", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			entered := make(chan string, 2)
			gate := make(chan struct{})
			rt := &fakeRuntime{seed: "ci-runner-gs-1", trackActive: true}
			rt.onSpawn = func(name string) {
				entered <- name
				<-gate
			}
			ctrl := New(Config{MaxRunners: 4, ActorPrefix: "ci-runner-"}, &fakeProvider{}, rt, nil, nil)

			done := make(chan error, 1)
			go func() { done <- ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: new(1)}) }()
			name := recvWithin(t, entered, "spawn")

			stale := substrate.ClusterState{Active: map[string]substrate.ActorInfo{}}
			if tc.exited {
				stale.Exited = []substrate.ActorInfo{{Name: name, UID: "uid-" + name, CreateTime: time.Now()}}
			}
			rt.listFn = func() substrate.ClusterState {
				close(gate)
				if err := recvWithin(t, done, "HandleEvent"); err != nil {
					t.Errorf("HandleEvent: %v", err)
				}
				return stale
			}
			ctrl.Reap(ctx)
			if len(rt.deleted) != 0 {
				t.Errorf("Reap deleted a runner that just started: %v", rt.deleted)
			}
			if got := stateCounts(ctrl); got[stateIdle] != 1 || len(got) != 1 {
				t.Errorf("expected the started runner to stay idle, got states %v", got)
			}
			if got := rt.spawnedCount(); got != 1 {
				t.Fatalf("expected no duplicate runner, got %d spawns", got)
			}

			// The same listing from a later sweep is real evidence: the runner is replaced.
			rt.listFn = func() substrate.ClusterState { return stale }
			ctrl.Reap(ctx)
			if got := rt.spawnedCount(); got != 2 {
				t.Errorf("expected the next sweep to replace the lost runner, got %d spawns", got)
			}
			if wantDeleted := tc.exited; (len(rt.deleted) == 1) != wantDeleted {
				t.Errorf("deleted=%v, want a delete: %t", rt.deleted, wantDeleted)
			}
		})
	}
}

// blockFirstDelete makes the first DeleteRunner call send its runner on entered and wait for gate.
func blockFirstDelete(rt *fakeRuntime) (entered chan string, gate chan struct{}) {
	entered, gate = make(chan string, 1), make(chan struct{})
	var calls atomic.Int32
	rt.deleteFn = func(name string) {
		if calls.Add(1) == 1 {
			entered <- name
			<-gate
		}
	}
	return entered, gate
}

func TestControllerCompletionDoesNotRefillObsoleteDemand(t *testing.T) {
	ctx := context.Background()
	rt := &fakeRuntime{seed: "ci-runner-gs-1", trackActive: true}
	ctrl := New(Config{MaxRunners: 4, ActorPrefix: "ci-runner-"}, &fakeProvider{}, rt, nil, nil)
	if err := ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: new(2)}); err != nil {
		t.Fatal(err)
	}
	ev := provider.Event{AssignedJobs: new(0)}
	for _, name := range rt.spawned {
		ev.Completed = append(ev.Completed, provider.JobCompleted{RunnerName: name, Result: "succeeded"})
	}

	entered, gate := blockFirstDelete(rt)
	done := make(chan error, 1)
	go func() { done <- ctrl.HandleEvent(ctx, ev) }()
	recvWithin(t, entered, "first delete")

	ctrl.Reap(ctx)
	if got := rt.spawnedCount(); got != 2 {
		t.Errorf("Reap started %d replacements for completed jobs", got-2)
	}
	close(gate)
	if err := recvWithin(t, done, "HandleEvent"); err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	if got := stateCounts(ctrl); len(got) != 0 || rt.spawnedCount() != 2 {
		t.Errorf("expected no runners left and no new spawns, got states %v, %d spawns", got, rt.spawnedCount())
	}
}

func TestControllerCompletionKeepsNewerDemand(t *testing.T) {
	ctx := context.Background()
	rt := &fakeRuntime{seed: "ci-runner-gs-1", trackActive: true}
	ctrl := New(Config{MaxRunners: 4, ActorPrefix: "ci-runner-"}, &fakeProvider{}, rt, nil, nil)
	if err := ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: new(1)}); err != nil {
		t.Fatal(err)
	}

	entered, gate := blockFirstDelete(rt)
	done := make(chan error, 1)
	go func() {
		done <- ctrl.HandleEvent(ctx, provider.Event{
			Completed:    []provider.JobCompleted{{RunnerName: rt.spawned[0]}},
			AssignedJobs: new(0),
		})
	}()
	recvWithin(t, entered, "delete")
	if err := ctrl.HandleEvent(ctx, provider.Event{AssignedJobs: new(3)}); err != nil {
		t.Fatal(err)
	}
	close(gate)
	if err := recvWithin(t, done, "HandleEvent"); err != nil {
		t.Fatal(err)
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.levelAssignedJobs != 3 {
		t.Errorf("the older event overwrote the demand: got %d assigned jobs, want 3", ctrl.levelAssignedJobs)
	}
}

func TestControllerBoundsSpawnsAcrossOverlappingScaleUps(t *testing.T) {
	const limit = 3
	var inFlight, peak atomic.Int32
	entered := make(chan struct{}, 12)
	gate := make(chan struct{})
	rt := &fakeRuntime{seed: "ci-runner-gs-1"}
	rt.onSpawn = func(string) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		entered <- struct{}{}
		<-gate
	}
	ctrl := New(Config{MaxRunners: 20, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: limit}, &fakeProvider{}, rt, nil, nil)

	done := make(chan error, 3)
	// The level demand counts the edge runners too, so it is reserved first.
	go func() { done <- ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: new(4)}) }()
	waitForStates(t, ctrl, map[runnerState]int{stateCreating: 4})
	for range 2 {
		go func() { done <- ctrl.HandleEvent(context.Background(), provider.Event{SpawnRequests: 4}) }()
	}
	waitForStates(t, ctrl, map[runnerState]int{stateCreating: 12})
	for range limit {
		recvWithin(t, entered, "spawns up to the limit")
	}
	select {
	case <-entered:
		t.Errorf("more than %d spawns in flight across scale-ups", limit)
	case <-time.After(50 * time.Millisecond):
	}
	close(gate)
	for range 3 {
		if err := recvWithin(t, done, "HandleEvent"); err != nil {
			t.Errorf("HandleEvent: %v", err)
		}
	}
	if got := peak.Load(); got != limit {
		t.Errorf("expected peak concurrency %d, got %d", limit, got)
	}
	waitForStates(t, ctrl, map[runnerState]int{stateIdle: 12})
	if got := len(ctrl.spawnSem); got != 0 {
		t.Errorf("%d spawn slots leaked", got)
	}
}

func waitForStates(t *testing.T, ctrl *Controller, want map[runnerState]int) {
	t.Helper()
	for deadline := time.Now().Add(testWait); ; time.Sleep(time.Millisecond) {
		got := stateCounts(ctrl)
		if maps.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("got runner states %v, want %v", got, want)
		}
	}
}

func TestControllerCancelledContextReleasesUnstartedReservations(t *testing.T) {
	t.Run("before_first_spawn", func(t *testing.T) {
		rt := &fakeRuntime{seed: "ci-runner-gs-1"}
		ctrl := New(Config{MaxRunners: 10, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: 2}, &fakeProvider{}, rt, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := ctrl.HandleEvent(ctx, provider.Event{SpawnRequests: 6}); !errors.Is(err, context.Canceled) {
			t.Errorf("got error %v, want %v", err, context.Canceled)
		}
		if got := stateCounts(ctrl); len(got) != 0 || rt.spawnedCount() != 0 || len(ctrl.spawnSem) != 0 {
			t.Errorf("states=%v spawned=%d slots=%d, want none", got, rt.spawnedCount(), len(ctrl.spawnSem))
		}
	})

	t.Run("while_spawns_are_in_flight", func(t *testing.T) {
		entered := make(chan string, 12)
		gate := make(chan struct{})
		rt := &fakeRuntime{seed: "ci-runner-gs-1"}
		rt.onSpawn = func(name string) {
			entered <- name
			<-gate
		}
		ctrl := New(Config{MaxRunners: 20, ActorPrefix: "ci-runner-", MaxConcurrentSpawns: 2}, &fakeProvider{}, rt, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		holder := make(chan error, 1)
		go func() { holder <- ctrl.HandleEvent(ctx, provider.Event{SpawnRequests: 6}) }()
		for range 2 {
			recvWithin(t, entered, "2 spawns in flight")
		}
		// This batch gets no slot. It must return on cancel, before the first batch frees one.
		waiter := make(chan error, 1)
		go func() { waiter <- ctrl.HandleEvent(ctx, provider.Event{SpawnRequests: 4}) }()
		waitForStates(t, ctrl, map[runnerState]int{stateCreating: 10})
		cancel()
		if err := recvWithin(t, waiter, "waiting HandleEvent"); !errors.Is(err, context.Canceled) {
			t.Errorf("waiting batch: got error %v, want %v", err, context.Canceled)
		}
		waitForStates(t, ctrl, map[runnerState]int{stateCreating: 6})

		// The spawns in flight complete; the other 4 reservations of their batch are released.
		close(gate)
		if err := recvWithin(t, holder, "HandleEvent"); !errors.Is(err, context.Canceled) {
			t.Errorf("got error %v, want %v", err, context.Canceled)
		}
		if got := stateCounts(ctrl); got[stateIdle] != 2 || len(got) != 1 || rt.spawnedCount() != 2 || len(ctrl.spawnSem) != 0 {
			t.Errorf("states=%v spawned=%d slots=%d, want only the 2 started runners", got, rt.spawnedCount(), len(ctrl.spawnSem))
		}
	})
}
