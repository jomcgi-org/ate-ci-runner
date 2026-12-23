package controller

import (
	"context"
	"errors"
	"sync"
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
	tagCreateTime time.Time
	spawned       []string
	deleted    []string
	spawnErr   error
	deleteErr  error
	activeList map[string]substrate.ActorInfo
	exitedList []substrate.ActorInfo
	extActive  int
	busyPods   map[string]struct{}
	onSpawn    func(name string)
}

func (r *fakeRuntime) ActiveSeed(context.Context) (substrate.SeedRef, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return substrate.SeedRef{TemplateName: r.seed, TagCreateTime: r.tagCreateTime}, nil
}

func (r *fakeRuntime) SpawnRunner(_ context.Context, actorName string, _ substrate.SeedRef, _ provider.Bootstrap) (substrate.SpawnResult, error) {
	if r.onSpawn != nil {
		r.onSpawn(actorName)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.spawnErr != nil {
		return substrate.SpawnResult{}, r.spawnErr
	}
	r.spawned = append(r.spawned, actorName)
	return substrate.SpawnResult{UID: "uid-" + actorName, Duration: 150 * time.Millisecond}, nil
}

func (r *fakeRuntime) DeleteRunner(_ context.Context, actorName, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleteErr != nil {
		return r.deleteErr
	}
	r.deleted = append(r.deleted, actorName)
	return nil
}

func (r *fakeRuntime) ListActiveRunners(context.Context) (substrate.ClusterState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return substrate.ClusterState{
		Active:         r.activeList,
		Exited:         r.exitedList,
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

	// Simulate transient DeleteRunner failure: actor stays in stateDeleting and retries on Reap (H6).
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

	// Simulate Reap running concurrently while SpawnRunner is mid-flight and actor is SUSPENDED (H5).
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
	ctrl := New(Config{MaxRunners: 4, RunnersPerWorker: 2, ActorPrefix: "ci-runner-"}, prov, rt, metrics, nil)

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

	// Clear ResourceExhausted and run Reap: should adopt existing actor AND spawn the remaining 1 (H6 + H12).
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
