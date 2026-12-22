package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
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
	mu          sync.Mutex
	seed        string
	spawned     []string
	deleted     []string
	spawnErr    error
	activeList  map[string]bool
	exitedList  []string
	spawnCalled int
}

func (r *fakeRuntime) ActiveSeedTemplate(context.Context) (string, error) {
	return r.seed, nil
}

func (r *fakeRuntime) SpawnRunner(_ context.Context, actorName, _ string, _ provider.Bootstrap) (time.Duration, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spawnCalled++
	if r.spawnErr != nil {
		return 0, r.spawnErr
	}
	r.spawned = append(r.spawned, actorName)
	return 150 * time.Millisecond, nil
}

func (r *fakeRuntime) DeleteRunner(_ context.Context, actorName string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleted = append(r.deleted, actorName)
	return nil
}

func (r *fakeRuntime) ListActiveRunners(context.Context) (map[string]bool, []string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.activeList, r.exitedList, nil
}

func TestControllerScaleUpAndCompletion(t *testing.T) {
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

	done := rt.spawned[0]
	assignedAfter := 1
	if err := ctrl.HandleEvent(context.Background(), provider.Event{
		Completed:    []provider.JobCompleted{{RunnerName: done, JobID: "j1", Result: "succeeded"}},
		AssignedJobs: &assignedAfter,
	}); err != nil {
		t.Fatalf("HandleEvent complete: %v", err)
	}
	if len(rt.deleted) != 1 || rt.deleted[0] != done {
		t.Fatalf("expected %s deleted, got %v", done, rt.deleted)
	}
}

func TestControllerResourceExhaustedDoesNotFailBatch(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{
		seed:     "ci-runner-gs-1",
		spawnErr: status.Error(codes.ResourceExhausted, "pool full"),
	}
	ctrl := New(Config{MaxRunners: 4, RunnersPerWorker: 2}, prov, rt, nil, nil)

	assigned := 2
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
		t.Fatalf("ResourceExhausted should return nil to keep session alive, got %v", err)
	}
}

func TestControllerReapDeletesExitedAndPrunesMissing(t *testing.T) {
	prov := &fakeProvider{}
	rt := &fakeRuntime{seed: "ci-runner-gs-1"}
	ctrl := New(Config{MaxRunners: 4, RunnersPerWorker: 2}, prov, rt, nil, nil)

	assigned := 1
	if err := ctrl.HandleEvent(context.Background(), provider.Event{AssignedJobs: &assigned}); err != nil {
		t.Fatal(err)
	}
	rt.activeList = map[string]bool{}
	rt.exitedList = []string{"ci-runner-dead"}

	ctrl.Reap(context.Background())
	if ctrl.activeCount() != 0 {
		t.Fatalf("expected active count pruned to 0, got %d", ctrl.activeCount())
	}
	if len(rt.deleted) != 1 || rt.deleted[0] != "ci-runner-dead" {
		t.Fatalf("expected ci-runner-dead reaped, got %v", rt.deleted)
	}
}
