package remote

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// cluster is a Substrate control plane with a fixed number of workers.
type cluster struct {
	ateapi.UnimplementedControlServer
	workers int

	mu     sync.Mutex
	actors map[string]*ateapi.Actor
}

func (c *cluster) names(prefix string, state ateapi.ActorState) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var names []string
	for name, a := range c.actors {
		if strings.HasPrefix(name, prefix) && a.GetStatus().GetState() == state {
			names = append(names, name)
		}
	}
	return names
}

func (c *cluster) ListActorTemplates(context.Context, *ateapi.ListActorTemplatesRequest) (*ateapi.ListActorTemplatesResponse, error) {
	return &ateapi.ListActorTemplatesResponse{ActorTemplates: []*ateapi.ActorTemplate{{
		Metadata: &ateapi.ResourceMetadata{Name: "tpl-1", Uid: "tpl"},
		Status:   &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "golden"}}},
	}}}, nil
}

func (c *cluster) ListActors(context.Context, *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := &ateapi.ListActorsResponse{}
	for _, a := range c.actors {
		// Actors are replaced, never changed, so the response can share them.
		res.Actors = append(res.Actors, a)
	}
	return res, nil
}

func (c *cluster) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := req.GetActor().GetMetadata().GetName()
	c.actors[name] = &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Name: name, Uid: "uid-" + name, CreateTime: timestamppb.Now()},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	return c.actors[name], nil
}

func (c *cluster) CreateActorEgressPolicy(context.Context, *ateapi.CreateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	return &ateapi.EgressPolicy{}, nil
}

func (c *cluster) setStatusLocked(name string, st *ateapi.ActorStatus) {
	c.actors[name] = &ateapi.Actor{Metadata: c.actors[name].GetMetadata(), Status: st}
}

func (c *cluster) ResumeActor(_ context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := req.GetActor().GetName()
	actor, busy := c.actors[name], 0
	if actor == nil {
		return nil, status.Error(codes.NotFound, name)
	}
	for _, a := range c.actors {
		if a.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_RUNNING {
			busy++
		}
	}
	if busy >= c.workers {
		return nil, status.Error(codes.ResourceExhausted, "no free worker")
	}
	c.setStatusLocked(name, &ateapi.ActorStatus{
		State:                  ateapi.ActorState_ACTOR_STATE_RUNNING,
		LastAssignedGeneration: actor.GetStatus().GetLastAssignedGeneration() + 1,
	})
	return &ateapi.ResumeActorResponse{}, nil
}

func (c *cluster) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := req.GetActor().GetName()
	gen := c.actors[name].GetStatus().GetLastAssignedGeneration()
	c.setStatusLocked(name, &ateapi.ActorStatus{
		State:                  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		LastAssignedGeneration: gen,
		Snapshots: []*ateapi.Snapshot{{
			Generation:      gen,
			Owner:           ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
			DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED},
		}},
	})
	return &ateapi.SuspendActorResponse{}, nil
}

func (c *cluster) DeleteActor(_ context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := req.GetActor().GetName()
	actor := c.actors[name]
	if actor == nil {
		return nil, status.Error(codes.NotFound, name)
	}
	delete(c.actors, name)
	return actor, nil
}

type noJobs struct{}

func (noJobs) Name() string                                     { return "none" }
func (noJobs) DefaultEgressHosts() []string                     { return nil }
func (noJobs) Run(context.Context, int, provider.Handler) error { return nil }
func (noJobs) MintBootstrap(_ context.Context, name string) (provider.Bootstrap, error) {
	return provider.Bootstrap{RunnerName: name, Command: []string{"true"}}, nil
}

// TestSuspendedSessionGetsWorkerFromIdleStandbys runs a real runner controller next to the
// session controller. Its standbys take every worker while a session is suspended.
func TestSuspendedSessionGetsWorkerFromIdleStandbys(t *testing.T) {
	const workers = 2
	fake := &cluster{workers: workers, actors: map[string]*ateapi.Actor{}}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateapi.RegisterControlServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, `{"ok":true,"exec_id":"e1","done":true}`)
	}))
	t.Cleanup(router.Close)
	client := func(prefix string) *substrate.Client {
		c, err := substrate.NewClient(conn, router.URL, nil, substrate.ClientConfig{
			Atespace: "ci", TemplatePref: "tpl-", ActorPrefix: prefix, AllowInsecureRouter: true,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	h := newHarness(t, func(c *Config) { c.resumeCapacityWait = time.Millisecond })
	h.c.rt = client("remote-")
	exec := func() {
		t.Helper()
		frames := h.exec("s1", echo("x"))
		if last := frames[len(frames)-1]; *last.Code != 0 {
			t.Fatalf("last = %+v", last)
		}
	}
	exec()
	h.advance(5 * time.Minute)
	h.c.Reap(t.Context())
	h.waitState("s1", StateSuspended)

	ci := controller.New(controller.Config{MinRunners: workers, MaxRunners: workers, ActorPrefix: "gh-", SpawnTimeout: 5 * time.Second},
		noJobs{}, client("gh-"), controller.NewMetrics("ns", "pool"), nil)
	jobs := 0
	if err := ci.HandleEvent(t.Context(), provider.Event{AssignedJobs: &jobs}); err != nil {
		t.Fatal(err)
	}
	ci.Reap(t.Context())
	const running, suspended = ateapi.ActorState_ACTOR_STATE_RUNNING, ateapi.ActorState_ACTOR_STATE_SUSPENDED
	if standbys := fake.names("gh-", running); len(standbys) != workers {
		t.Fatalf("standbys = %q, want all workers taken although a session is parked", standbys)
	}

	reapCtx, stop := context.WithCancel(t.Context())
	var reaper sync.WaitGroup
	reaper.Go(func() {
		for reapCtx.Err() == nil {
			ci.Reap(reapCtx)
			time.Sleep(20 * time.Millisecond)
		}
	})
	exec()
	stop()
	reaper.Wait()
	if got := fake.names("remote-", running); len(got) != 1 || h.state("s1") != StateRunning {
		t.Errorf("session actors = %q, state = %q", got, h.state("s1"))
	}
	if left := fake.names("", suspended); len(left) != 0 {
		t.Errorf("suspended actors left: %q", left)
	}
	if standbys := fake.names("gh-", running); len(standbys) != workers-1 {
		t.Errorf("standbys = %q, want one less", standbys)
	}
}
