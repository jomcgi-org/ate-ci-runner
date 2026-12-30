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
	templates         []*ateapi.ActorTemplate
	tags              []*ateapi.Tag
	actors            []*ateapi.Actor
	createdActors     []string
	createdSourceTags map[string]string
	deletedActors     []string
	deletedUIDs       map[string]string
	egressPolicies    map[string]*ateapi.EgressPolicy
	resumedActors     []string
}

func (f *fakeControl) ListActorTemplates(_ context.Context, _ *ateapi.ListActorTemplatesRequest) (*ateapi.ListActorTemplatesResponse, error) {
	return &ateapi.ListActorTemplatesResponse{ActorTemplates: f.templates}, nil
}

func (f *fakeControl) ListTags(_ context.Context, _ *ateapi.ListTagsRequest) (*ateapi.ListTagsResponse, error) {
	return &ateapi.ListTagsResponse{Tags: f.tags}, nil
}

func (f *fakeControl) ListActors(_ context.Context, _ *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	return &ateapi.ListActorsResponse{Actors: f.actors}, nil
}

func (f *fakeControl) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	name := req.GetActor().GetMetadata().GetName()
	f.createdActors = append(f.createdActors, name)
	if f.createdSourceTags == nil {
		f.createdSourceTags = make(map[string]string)
	}
	f.createdSourceTags[name] = req.GetActor().GetSourceTag().GetName()
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: req.GetActor().GetMetadata().GetAtespace(),
			Name:     name,
			Uid:      "uid-" + name,
		},
	}, nil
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
	name := req.GetActor().GetName()
	f.deletedActors = append(f.deletedActors, name)
	if f.deletedUIDs == nil {
		f.deletedUIDs = make(map[string]string)
	}
	f.deletedUIDs[name] = req.GetOptions().GetUid()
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

func TestValidateRouterEndpoint(t *testing.T) {
	if err := ValidateRouterEndpoint("https://atenet-router.ate-system.svc:443", "atenet-router.ate-system.svc"); err != nil {
		t.Fatalf("expected valid endpoint, got %v", err)
	}
	if err := ValidateRouterEndpoint("http://atenet-router.ate-system.svc", "atenet-router.ate-system.svc"); err == nil {
		t.Fatal("expected error for http:// router URL")
	}
	if err := ValidateRouterEndpoint("https://user:pass@atenet-router.ate-system.svc", "atenet-router.ate-system.svc"); err == nil {
		t.Fatal("expected error for userinfo in router URL")
	}
	if err := ValidateRouterEndpoint("https://atenet-router.ate-system.svc", ""); err == nil {
		t.Fatal("expected error for empty server name")
	}
}

func TestResolveTLSHostsAndPolicy(t *testing.T) {
	hosts, err := ResolveTLSHosts(EgressConfig{
		Presets:      []string{"bazel-bcr", "go-proxy"},
		AllowedHosts: []string{"custom.internal", "bcr.bazel.build"},
	}, []string{"github.com"})
	if err != nil {
		t.Fatalf("ResolveTLSHosts: %v", err)
	}
	for _, want := range []string{"github.com", "bcr.bazel.build", "proxy.golang.org", "go.dev", "custom.internal"} {
		if !slices.Contains(hosts, want) {
			t.Fatalf("expected host %q in %v", want, hosts)
		}
	}
	if _, err := ResolveTLSHosts(EgressConfig{Presets: []string{"no-such-preset"}}, nil); err == nil {
		t.Fatal("expected error for unknown preset")
	}
}

func TestActiveSeedTemplateExcludesDeletingAndFailed(t *testing.T) {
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
				Metadata: &ateapi.ResourceMetadata{
					Name:       "ci-runner-gs-deleting",
					CreateTime: timestamppb.New(t3),
					DeleteTime: timestamppb.New(t3),
				},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "tag-3"}},
				},
			},
		},
	}

	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	got, err := client.ActiveSeedTemplate(context.Background())
	if err != nil {
		t.Fatalf("ActiveSeedTemplate: %v", err)
	}
	if got != "ci-runner-gs-new" {
		t.Fatalf("want ci-runner-gs-new, got %q", got)
	}
}

func TestSpawnRunnerDispatchesGenericAndReturnsUID(t *testing.T) {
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
	client, err := NewClient(conn, router.URL, nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-",
		ActorPrefix:         "ci-runner-",
		HTTPEgress:          []HTTPEgressRule{{Hostnames: []string{"cache.ci.svc.cluster.local"}, Ports: []int32{50051}}},
		TLSHosts:            []string{"github.com"},
		ExtraEnv:            map[string]string{"CACHE_URL": "grpc://cache.ci.svc.cluster.local:50051", "MODE": "default"},
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	res, err := client.SpawnRunner(context.Background(), "ci-runner-abc", SeedRef{
		TemplateName: "ci-runner-gs-1",
		TemplateUID:  "tpl-uid-1",
		SourceTag:    "ci-runner-t-2-abcdef123456-1700000000",
	}, provider.Bootstrap{
		Command: []string{"/opt/actions-runner/bin/Runner.Listener", "run", "--jitconfig", "xyz"},
		Env:     map[string]string{"MODE": "provider"},
		WorkDir: "/tmp/runner-work",
	})
	if err != nil {
		t.Fatalf("SpawnRunner: %v", err)
	}
	if fake.createdSourceTags["ci-runner-abc"] != "ci-runner-t-2-abcdef123456-1700000000" {
		t.Fatalf("expected source_tag passed to CreateActor, got %q", fake.createdSourceTags["ci-runner-abc"])
	}
	if res.UID != "uid-ci-runner-abc" {
		t.Fatalf("expected UID uid-ci-runner-abc, got %q", res.UID)
	}
	if receivedHeader != "ci-runners/ci-runner-abc" {
		t.Fatalf("unexpected target header: %q", receivedHeader)
	}
	if received.RunnerName != "ci-runner-abc" || received.Env["MODE"] != "provider" || received.Env["CACHE_URL"] != "grpc://cache.ci.svc.cluster.local:50051" {
		t.Fatalf("unexpected dispatch payload: %+v", received)
	}
	pol := fake.egressPolicies["ci-runner-abc"]
	if pol == nil || len(pol.Rules) != 2 {
		t.Fatalf("expected 2 egress rules, got %+v", pol)
	}
}

func TestSpawnRunnerRollsBackWithUIDOnDispatchFailure(t *testing.T) {
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer router.Close()

	fake := &fakeControl{}
	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, router.URL, nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.SpawnRunner(context.Background(), "ci-runner-fail", SeedRef{TemplateName: "ci-runner-gs-1"}, provider.Bootstrap{
		Command: []string{"/bin/true"},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if fake.deletedUIDs["ci-runner-fail"] != "uid-ci-runner-fail" {
		t.Fatalf("expected rollback delete with UID precondition, got %+v", fake.deletedUIDs)
	}
}

func TestDeleteRunnerIgnoresNotFound(t *testing.T) {
	fake := &notFoundDeleteControl{}
	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteRunner(context.Background(), "missing", "uid-1"); err != nil {
		t.Fatalf("expected nil on NotFound, got %v", err)
	}
}

type notFoundDeleteControl struct {
	ateapi.UnimplementedControlServer
}

func (notFoundDeleteControl) DeleteActor(context.Context, *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	return nil, status.Error(codes.NotFound, "not found")
}

func TestEgressPolicyActorJWTAndExtraEnv(t *testing.T) {
	pol := BuildEgressPolicy(
		"trusted-ci",
		[]HTTPEgressRule{
			{
				Hostnames: []string{"rbe.internal.svc"},
				Ports:     []int32{50051},
				Effects: &HTTPEgressEffects{
					ReplaceHeaders: []CredentialHeaderConfig{
						{
							Header: "Authorization",
							Prefix: "Bearer ",
							ActorJWT: &ActorJWTConfig{
								Audiences:         []string{"rbe-trusted"},
								ExpirationSeconds: 300,
							},
						},
					},
				},
			},
		},
		[]HTTPSEgressRule{
			{
				Hostnames: []string{"cache.internal.svc"},
				Effects: &HTTPEgressEffects{
					ReplaceHeaders: []CredentialHeaderConfig{
						{
							Header:        "X-Cache-Auth",
							CredentialURI: "k8s://ate-system/cache-token/token",
						},
					},
				},
			},
		},
		[]string{"github.com"},
	)
	if len(pol.Rules) != 3 {
		t.Fatalf("expected 3 rules (http, https, tls), got %d", len(pol.Rules))
	}
	jwt := pol.Rules[0].GetHttp().GetEffects().GetReplaceHeaders()[0].GetActorJwt()
	if jwt == nil || len(jwt.Audiences) != 1 || jwt.Audiences[0] != "rbe-trusted" || jwt.ExpirationSeconds != 300 {
		t.Fatalf("unexpected actor_jwt: %+v", jwt)
	}
	httpsPorts := pol.Rules[1].GetHttps().GetPorts().GetNumbers()
	if len(httpsPorts) != 1 || httpsPorts[0] != 443 {
		t.Fatalf("expected default port 443 on https rule, got %v", httpsPorts)
	}
}

func TestBuildEgressPolicyExcludesHTTPS443HostsFromTLSPassthrough(t *testing.T) {
	pol := BuildEgressPolicy(
		"bazel-rbe",
		nil,
		[]HTTPSEgressRule{
			{
				Hostnames: []string{"ghcr.io"},
				Effects: &HTTPEgressEffects{
					ReplaceHeaders: []CredentialHeaderConfig{
						{
							Header:        "Authorization",
							Prefix:        "Basic ",
							CredentialURI: "ate-secret://k8s.io/default/bazel-rbe/ghcr-ro/auth",
						},
					},
				},
			},
		},
		[]string{"ghcr.io", "github.com"},
	)
	if len(pol.Rules) != 2 {
		t.Fatalf("expected 2 rules (https + tls passthrough), got %d", len(pol.Rules))
	}
	if got := pol.Rules[0].GetHttps().GetHostnames(); len(got) != 1 || got[0] != "ghcr.io" {
		t.Fatalf("unexpected https hostnames: %v", got)
	}
	if got := pol.Rules[1].GetTlsPassthrough().GetHostnames(); len(got) != 1 || got[0] != "github.com" {
		t.Fatalf("expected ghcr.io to be stripped from tls passthrough, got %v", got)
	}
}

func TestActiveSeedTemplateFallsBackToNonGoldenTemplate(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	fake := &fakeControl{
		templates: []*ateapi.ActorTemplate{
			{
				Metadata: &ateapi.ResourceMetadata{Name: "microvm-gs-abc", CreateTime: timestamppb.New(t1)},
				SnapshotConfig: &ateapi.SnapshotConfig{
					PreferredFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
					GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
						Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
					},
				},
			},
		},
	}
	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "microvm-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.ActiveSeedTemplate(context.Background())
	if err != nil {
		t.Fatalf("ActiveSeedTemplate: %v", err)
	}
	if got != "microvm-gs-abc" {
		t.Fatalf("want microvm-gs-abc, got %q", got)
	}
}

func TestQualifyClusterDomainExpandsShortSvcHosts(t *testing.T) {
	cfg := QualifyEgressConfig(EgressConfig{
		HTTPRules:    []HTTPEgressRule{{Hostnames: []string{"build.ci.svc"}, Ports: []int32{50051}}},
		HTTPSRules:   []HTTPSEgressRule{{Hostnames: []string{"registry.ci.svc"}, Ports: []int32{443}}},
		AllowedHosts: []string{"cache.ci.svc", "github.com"},
	}, "cluster.local")
	if cfg.HTTPRules[0].Hostnames[0] != "build.ci.svc.cluster.local" {
		t.Fatalf("unexpected qualified host %v", cfg.HTTPRules[0].Hostnames)
	}
	if cfg.HTTPSRules[0].Hostnames[0] != "registry.ci.svc.cluster.local" {
		t.Fatalf("unexpected qualified HTTPS host %v", cfg.HTTPSRules[0].Hostnames)
	}
	if cfg.AllowedHosts[0] != "cache.ci.svc.cluster.local" || cfg.AllowedHosts[1] != "github.com" {
		t.Fatalf("unexpected qualified allowed hosts %v", cfg.AllowedHosts)
	}

	gotEnv := QualifyExtraEnv(map[string]string{
		"CACHE_URL":     "grpc://build.ci.svc:50051",
		"API_URL":       "https://api.ci.svc/v1",
		"ALREADY_FQDN":  "grpc://build.ci.svc.cluster.local:50051",
		"EXTERNAL_URL":  "https://example.com:443/path",
		"PLAIN_SETTING": "enabled",
	}, "cluster.local")
	if gotEnv["CACHE_URL"] != "grpc://build.ci.svc.cluster.local:50051" {
		t.Fatalf("CACHE_URL = %q, want qualified", gotEnv["CACHE_URL"])
	}
	if gotEnv["API_URL"] != "https://api.ci.svc.cluster.local/v1" {
		t.Fatalf("API_URL = %q, want qualified", gotEnv["API_URL"])
	}
	if gotEnv["ALREADY_FQDN"] != "grpc://build.ci.svc.cluster.local:50051" {
		t.Fatalf("ALREADY_FQDN = %q, want unchanged", gotEnv["ALREADY_FQDN"])
	}
	if gotEnv["EXTERNAL_URL"] != "https://example.com:443/path" {
		t.Fatalf("EXTERNAL_URL = %q, want unchanged", gotEnv["EXTERNAL_URL"])
	}
	if gotEnv["PLAIN_SETTING"] != "enabled" {
		t.Fatalf("PLAIN_SETTING = %q, want unchanged", gotEnv["PLAIN_SETTING"])
	}
	if unchanged := QualifyExtraEnv(map[string]string{"CACHE_URL": "grpc://build.ci.svc:50051"}, ""); unchanged["CACHE_URL"] != "grpc://build.ci.svc:50051" {
		t.Fatalf("empty clusterDomain should not rewrite extraEnv: %v", unchanged)
	}
}

func TestActiveSeedSelectsNewestCompletedSameTemplateTag(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)
	t4 := t3.Add(time.Minute)

	fake := &fakeControl{
		templates: []*ateapi.ActorTemplate{
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-v1", Uid: "uid-tpl-1", CreateTime: timestamppb.New(t1)},
				Status: &ateapi.ActorTemplateStatus{
					GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "golden-1"}},
				},
			},
		},
		tags: []*ateapi.Tag{
			// Older completed tag for same template.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-1-aaaa-1", CreateTime: timestamppb.New(t1)},
				Status: &ateapi.TagStatus{
					ActorTemplateUid: "uid-tpl-1",
					Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
				},
			},
			// Newest completed tag for same template (winner).
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-2-bbbb-2", CreateTime: timestamppb.New(t2)},
				Status: &ateapi.TagStatus{
					ActorTemplateUid: "uid-tpl-1",
					Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
				},
			},
			// Newer pending tag must be ignored.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-3-cccc-3", CreateTime: timestamppb.New(t3)},
				Status: &ateapi.TagStatus{
					ActorTemplateUid: "uid-tpl-1",
					Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING}},
				},
			},
			// Newer completed staging tag (not verified yet) must be ignored.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "stg-ci-runner-t-3-cccc-3", CreateTime: timestamppb.New(t3)},
				Status: &ateapi.TagStatus{
					ActorTemplateUid: "uid-tpl-1",
					Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
				},
			},
			// Newer completed tag from a different template UID must be ignored.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-t-4-dddd-4", CreateTime: timestamppb.New(t4)},
				Status: &ateapi.TagStatus{
					ActorTemplateUid: "uid-other-tpl",
					Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
				},
			},
		},
	}

	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-gs-",
		TagPrefix:           "ci-runner-t-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	seed, err := client.ActiveSeed(context.Background())
	if err != nil {
		t.Fatalf("ActiveSeed: %v", err)
	}
	if seed.TemplateName != "ci-runner-gs-v1" || seed.TemplateUID != "uid-tpl-1" {
		t.Fatalf("unexpected template: %+v", seed)
	}
	if seed.SourceTag != "ci-runner-t-2-bbbb-2" {
		t.Fatalf("want source tag ci-runner-t-2-bbbb-2, got %q", seed.SourceTag)
	}
}

func TestListActiveRunnersTracksBusyWorkerPods(t *testing.T) {
	now := time.Now()
	fake := &fakeControl{
		actors: []*ateapi.Actor{
			// Active runner on target pool.
			{
				Metadata:  &ateapi.ResourceMetadata{Name: "ci-runner-1", Uid: "u1", CreateTime: timestamppb.New(now)},
				SourceTag: &ateapi.ObjectRef{Atespace: "ci-runners", Name: "ci-runner-t-2-bbbb-2"},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerNamespace: "substrate-ci",
						WorkerPool:      "ci-runners",
						WorkerPod:       "ci-runners-pod-a",
					},
				},
			},
			// External maintenance actor suspending on target pool (must stay protected).
			{
				Metadata: &ateapi.ResourceMetadata{Name: "tag-refresh-1", Uid: "u2", CreateTime: timestamppb.New(now)},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_SUSPENDING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerNamespace: "substrate-ci",
						WorkerPool:      "ci-runners",
						WorkerPod:       "ci-runners-pod-b",
					},
				},
			},
			// Crashed runner (must NOT be protected).
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-crashed", Uid: "u3", CreateTime: timestamppb.New(now)},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_CRASHED,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerNamespace: "substrate-ci",
						WorkerPool:      "ci-runners",
						WorkerPod:       "ci-runners-pod-c",
					},
				},
			},
			// Active actor on a different pool (filtered out).
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-other", Uid: "u4", CreateTime: timestamppb.New(now)},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerNamespace: "substrate-other",
						WorkerPool:      "other-pool",
						WorkerPod:       "other-pod-d",
					},
				},
			},
		},
	}

	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-gs-",
		ActorPrefix:         "ci-runner-",
		PoolNamespace:       "substrate-ci",
		PoolName:            "ci-runners",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	state, err := client.ListActiveRunners(context.Background())
	if err != nil {
		t.Fatalf("ListActiveRunners: %v", err)
	}
	if len(state.Active) != 2 || len(state.Exited) != 1 || state.ExternalActive != 1 {
		t.Fatalf("unexpected counts: active=%d exited=%d ext=%d", len(state.Active), len(state.Exited), state.ExternalActive)
	}
	if state.Active["ci-runner-1"].SourceTag != "ci-runner-t-2-bbbb-2" {
		t.Fatalf("expected SourceTag populated on Active ActorInfo, got %q", state.Active["ci-runner-1"].SourceTag)
	}
	if len(state.BusyWorkerPods) != 2 {
		t.Fatalf("expected 2 busy worker pods, got %+v", state.BusyWorkerPods)
	}
	if _, ok := state.BusyWorkerPods["ci-runners-pod-a"]; !ok {
		t.Fatalf("missing ci-runners-pod-a in %+v", state.BusyWorkerPods)
	}
	if _, ok := state.BusyWorkerPods["ci-runners-pod-b"]; !ok {
		t.Fatalf("missing ci-runners-pod-b in %+v", state.BusyWorkerPods)
	}
}

func TestListActiveRunnersSurfacesDeletingRunnersForReap(t *testing.T) {
	now := time.Now()
	deleted, updated := now.Add(-time.Hour), now.Add(-time.Minute)
	fake := &fakeControl{
		actors: []*ateapi.Actor{
			// Runner actor stuck in ACTOR_STATE_DELETING after timed-out rollback.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-deleting", Uid: "u-del-1", CreateTime: timestamppb.New(now), UpdateTime: timestamppb.New(updated)},
				Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING},
			},
			// Runner actor with DeleteTime set while still listed.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-deltime", Uid: "u-del-2", CreateTime: timestamppb.New(now), UpdateTime: timestamppb.New(updated), DeleteTime: timestamppb.New(deleted)},
				Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
			},
			// Maintenance actor stuck in DELETING after a timed-out cleanup must
			// also be retried by the reaper without counting as ExternalActive.
			{
				Metadata: &ateapi.ResourceMetadata{Name: "tag-refresh-deleting", Uid: "u-ext-del", CreateTime: timestamppb.New(now), UpdateTime: &timestamppb.Timestamp{}},
				Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING},
			},
			{
				Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-crashed", Uid: "u-crash", CreateTime: timestamppb.New(now), UpdateTime: timestamppb.New(updated)},
				Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_CRASHED},
			},
		},
	}

	conn := startFakeControl(t, fake)
	client, err := NewClient(conn, "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-gs-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	state, err := client.ListActiveRunners(context.Background())
	if err != nil {
		t.Fatalf("ListActiveRunners: %v", err)
	}
	if len(state.Active) != 0 || state.ExternalActive != 0 {
		t.Fatalf("expected no active/external actors, got active=%d ext=%d", len(state.Active), state.ExternalActive)
	}
	if len(state.Exited) != 4 {
		t.Fatalf("expected 3 deleting actors and 1 crashed actor in Exited, got %+v", state.Exited)
	}
	wantSince := map[string]time.Time{
		"ci-runner-deleting":   updated,
		"ci-runner-deltime":    deleted, // the delete time wins over the update time
		"tag-refresh-deleting": {},
	}
	for _, info := range state.Exited {
		since, deleting := wantSince[info.Name]
		if info.Deleting != deleting || !info.DeleteSince.Equal(since) {
			t.Errorf("%s: Deleting = %t, DeleteSince = %v; want %t, %v", info.Name, info.Deleting, info.DeleteSince, deleting, since)
		}
		if deleting && !info.CreateTime.IsZero() {
			t.Fatalf("deleting actor %s must have zero CreateTime to bypass suspended grace period", info.Name)
		}
	}
}

func TestValidateTagPrefixReservesStagingPrefix(t *testing.T) {
	conn := startFakeControl(t, &fakeControl{})
	for prefix, wantOK := range map[string]bool{
		"":             true,
		"ci-":          true,
		"ci-stg-":      true,
		"stage-":       true,
		"sta-":         true,
		"stg-":         false,
		"stg-ci-":      false,
		"STG-ci-":      false,
		"  Stg-ci-t- ": false,
		// These match every staging tag, because "stg-" starts with them.
		"s":   false,
		"st":  false,
		"stg": false,
	} {
		if err := ValidateTagPrefix(prefix); (err == nil) != wantOK {
			t.Errorf("ValidateTagPrefix(%q) = %v, want ok %t", prefix, err, wantOK)
		}
		_, err := NewClient(conn, "http://unused", nil, ClientConfig{
			Atespace:            "ci-runners",
			TemplatePref:        "ci-runner-gs-",
			TagPrefix:           prefix,
			ActorPrefix:         "ci-runner-",
			AllowInsecureRouter: true,
		}, nil)
		if (err == nil) != wantOK {
			t.Errorf("NewClient with tag prefix %q: error %v, want ok %t", prefix, err, wantOK)
		}
	}
}

// TestActiveSeedSkipsStagingTagsForAnyPrefix bypasses the check in NewClient: even with a prefix
// that matches staging tags, an unverified tag is not dispatched.
func TestActiveSeedSkipsStagingTagsForAnyPrefix(t *testing.T) {
	now := time.Now()
	fake := &fakeControl{
		templates: []*ateapi.ActorTemplate{{
			Metadata: &ateapi.ResourceMetadata{Name: "ci-runner-gs-v1", Uid: "uid-tpl-1", CreateTime: timestamppb.New(now)},
			Status: &ateapi.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: &ateapi.ObjectRef{Name: "golden-1"}},
			},
		}},
		tags: []*ateapi.Tag{{
			Metadata: &ateapi.ResourceMetadata{Name: "stg-ci-1-aaaaaaaaaaaa-1797978000", CreateTime: timestamppb.New(now)},
			Status: &ateapi.TagStatus{
				ActorTemplateUid: "uid-tpl-1",
				Snapshot:         &ateapi.Snapshot{DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}},
			},
		}},
	}
	client, err := NewClient(startFakeControl(t, fake), "http://unused", nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-gs-",
		ActorPrefix:         "ci-runner-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"stg-ci-", "s"} {
		client.cfg.TagPrefix = prefix
		seed, err := client.ActiveSeed(context.Background())
		if err != nil || seed.TemplateName != "ci-runner-gs-v1" || seed.SourceTag != "" {
			t.Errorf("prefix %q: ActiveSeed = %+v, %v; want the base golden snapshot", prefix, seed, err)
		}
	}
}
