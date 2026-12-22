package substrate

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

type fakeControl struct {
	ateapi.UnimplementedControlServer
	templates      []*ateapi.ActorTemplate
	actors         []*ateapi.Actor
	createdActors  []string
	deletedActors  []string
	egressPolicies map[string]*ateapi.EgressPolicy
	resumedActors  []string
}

func (f *fakeControl) ListActorTemplates(_ context.Context, _ *ateapi.ListActorTemplatesRequest) (*ateapi.ListActorTemplatesResponse, error) {
	return &ateapi.ListActorTemplatesResponse{ActorTemplates: f.templates}, nil
}

func (f *fakeControl) ListActors(_ context.Context, _ *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	return &ateapi.ListActorsResponse{Actors: f.actors}, nil
}

func (f *fakeControl) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	f.createdActors = append(f.createdActors, req.GetActor().GetMetadata().GetName())
	return req.GetActor(), nil
}

func (f *fakeControl) CreateActorEgressPolicy(_ context.Context, req *ateapi.CreateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	if f.egressPolicies == nil {
		f.egressPolicies = make(map[string]*ateapi.EgressPolicy)
	}
	f.egressPolicies[req.GetActor().GetName()] = req.GetEgressPolicy()
	return req.GetEgressPolicy(), nil
}

func (f *fakeControl) ResumeActor(_ context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	f.resumedActors = append(f.resumedActors, req.GetActor().GetName())
	return &ateapi.ResumeActorResponse{Resumed: true}, nil
}

func (f *fakeControl) DeleteActor(_ context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	f.deletedActors = append(f.deletedActors, req.GetActor().GetName())
	return &ateapi.Actor{}, nil
}

func startFakeControl(t *testing.T, svc ateapi.ControlServer) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	ateapi.RegisterControlServer(srv, svc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestResolveTLSHostsAndPolicy(t *testing.T) {
	hosts, err := ResolveTLSHosts(EgressConfig{
		Presets:      []string{"bazel-bcr", "go-proxy"},
		AllowedHosts: []string{"custom.internal", "bcr.bazel.build"},
	}, []string{"github.com"})
	if err != nil {
		t.Fatalf("ResolveTLSHosts: %v", err)
	}
	for _, want := range []string{"github.com", "bcr.bazel.build", "proxy.golang.org", "custom.internal"} {
		if !slices.Contains(hosts, want) {
			t.Fatalf("expected host %q in %v", want, hosts)
		}
	}
	if _, err := ResolveTLSHosts(EgressConfig{Presets: []string{"no-such-preset"}}, nil); err == nil {
		t.Fatal("expected error for unknown preset")
	}
}

func TestActiveSeedTemplateSelectsNewestReadyGolden(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	t3 := t2.Add(time.Hour)

	fake := &fakeControl{
		templates: []*ateapi.ActorTemplate{
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-old", CreateTime: timestamppb.New(t1)},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "tag-1"}},
				},
			},
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-new", CreateTime: timestamppb.New(t2)},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "tag-2"}},
				},
			},
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-failed", CreateTime: timestamppb.New(t3)},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{ErrorMessage: "warmup failed"},
				},
			},
		},
	}

	conn := startFakeControl(t, fake)
	client := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:     "ci-runners",
		TemplatePref: "ci-runner-",
		ActorPrefix:  "ci-runner-",
	}, nil)

	got, err := client.ActiveSeedTemplate(context.Background())
	if err != nil {
		t.Fatalf("ActiveSeedTemplate: %v", err)
	}
	if got != "ci-runner-gs-new" {
		t.Fatalf("want ci-runner-gs-new, got %q", got)
	}
}

func TestSpawnRunnerDispatchesGenericAndSetsEgress(t *testing.T) {
	var received provider.Bootstrap
	var receivedHeader string
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/dispatch" {
			http.Error(w, "wrong path", http.StatusNotFound)
			return
		}
		receivedHeader = r.Header.Get(targetActorHeader)
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer router.Close()

	fake := &fakeControl{}
	conn := startFakeControl(t, fake)
	client := NewClient(conn, router.URL, nil, ClientConfig{
		Atespace:     "ci-runners",
		TemplatePref: "ci-runner-",
		ActorPrefix:  "ci-runner-",
		DispatchMode: DispatchModeGeneric,
		HTTPEgress:   []HTTPEgressRule{{Hostnames: []string{"rbe.svc.cluster.local"}, Ports: []int32{50051}}},
		TLSHosts:     []string{"github.com"},
		RBEEndpoint:  "grpc://rbe.svc.cluster.local:50051",
	}, nil)

	_, err := client.SpawnRunner(context.Background(), "ci-runner-abc", "ci-runner-gs-1", provider.Bootstrap{
		Command: []string{"/opt/actions-runner/bin/Runner.Listener", "run", "--jitconfig", "xyz"},
		WorkDir: "/tmp/runner-work",
	})
	if err != nil {
		t.Fatalf("SpawnRunner: %v", err)
	}
	if receivedHeader != "ci-runners/ci-runner-abc" {
		t.Fatalf("unexpected target header: %q", receivedHeader)
	}
	if received.Env["RBE_ENDPOINT"] != "grpc://rbe.svc.cluster.local:50051" {
		t.Fatalf("expected RBE_ENDPOINT injected, got %+v", received.Env)
	}
	pol := fake.egressPolicies["ci-runner-abc"]
	if pol == nil || len(pol.Rules) != 2 {
		t.Fatalf("expected 2 egress rules, got %+v", pol)
	}
}

func TestSpawnRunnerRollsBackOnDispatchFailure(t *testing.T) {
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer router.Close()

	fake := &fakeControl{}
	conn := startFakeControl(t, fake)
	client := NewClient(conn, router.URL, nil, ClientConfig{
		Atespace:     "ci-runners",
		TemplatePref: "ci-runner-",
		ActorPrefix:  "ci-runner-",
	}, nil)

	_, err := client.SpawnRunner(context.Background(), "ci-runner-fail", "ci-runner-gs-1", provider.Bootstrap{
		Command: []string{"/bin/true"},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !slices.Contains(fake.deletedActors, "ci-runner-fail") {
		t.Fatalf("expected rollback delete, got %v", fake.deletedActors)
	}
}

func TestDeleteRunnerIgnoresNotFound(t *testing.T) {
	fake := &notFoundDeleteControl{}
	conn := startFakeControl(t, fake)
	client := NewClient(conn, "http://unused", nil, ClientConfig{Atespace: "ci-runners"}, nil)
	if err := client.DeleteRunner(context.Background(), "missing"); err != nil {
		t.Fatalf("expected nil on NotFound, got %v", err)
	}
}

type notFoundDeleteControl struct {
	ateapi.UnimplementedControlServer
}

func (notFoundDeleteControl) DeleteActor(context.Context, *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	return nil, status.Error(codes.NotFound, "not found")
}
