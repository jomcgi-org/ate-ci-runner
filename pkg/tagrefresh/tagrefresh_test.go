package tagrefresh

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

type fakeControl struct {
	ateapi.UnimplementedControlServer
	mu               sync.Mutex
	templates        []*ateapi.ActorTemplate
	tags             map[string]*ateapi.Tag
	actors           map[string]*ateapi.Actor
	createdActors    []*ateapi.Actor
	deletedActors    []string
	suspendedActors  []*ateapi.SuspendActorRequest
	createdTags      []string
	deletedTags      []string
	egressPolicies   map[string]*ateapi.EgressPolicy
	tagCompleteAfter      int
	getTagCalls           map[string]int
	actorDurableAfter     int
	getActorCalls         map[string]int
	createTagBeforeReady  bool
	resumeFailCount       int
	resumeCalls           int
	resumeErrFn           func(actorName string, call int) error
}

func newFakeControl() *fakeControl {
	return &fakeControl{
		tags:           make(map[string]*ateapi.Tag),
		actors:         make(map[string]*ateapi.Actor),
		egressPolicies: make(map[string]*ateapi.EgressPolicy),
		getTagCalls:    make(map[string]int),
		getActorCalls:  make(map[string]int),
	}
}

func (f *fakeControl) ListActorTemplates(_ context.Context, _ *ateapi.ListActorTemplatesRequest) (*ateapi.ListActorTemplatesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &ateapi.ListActorTemplatesResponse{ActorTemplates: f.templates}, nil
}

func (f *fakeControl) ListTags(_ context.Context, _ *ateapi.ListTagsRequest) (*ateapi.ListTagsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*ateapi.Tag, 0, len(f.tags))
	for _, t := range f.tags {
		out = append(out, t)
	}
	return &ateapi.ListTagsResponse{Tags: out}, nil
}

func (f *fakeControl) GetTag(_ context.Context, req *ateapi.GetTagRequest) (*ateapi.Tag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetTag().GetName()
	f.getTagCalls[name]++
	tag := f.tags[name]
	if f.getTagCalls[name] >= f.tagCompleteAfter {
		tag.Status.Snapshot.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	}
	return tag, nil
}

func (f *fakeControl) CreateTag(_ context.Context, req *ateapi.CreateTagRequest) (*ateapi.Tag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.actorDurableAfter > 0 {
		src := req.GetTag().GetSourceActor().GetName()
		if f.getActorCalls[src] < f.actorDurableAfter {
			f.createTagBeforeReady = true
		}
	}
	name := req.GetTag().GetMetadata().GetName()
	f.createdTags = append(f.createdTags, name)
	tplUID := ""
	if len(f.templates) > 0 {
		tplUID = f.templates[0].GetMetadata().GetUid()
	}
	state := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	if f.tagCompleteAfter > 1 {
		state = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	}
	tag := &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   req.GetTag().GetMetadata().GetAtespace(),
			Name:       name,
			Uid:        "uid-" + name,
			CreateTime: timestamppb.New(time.Now()),
		},
		Scope:       req.GetTag().GetScope(),
		SourceActor: req.GetTag().GetSourceActor(),
		Status: &ateapi.TagStatus{
			ActorTemplateUid: tplUID,
			Snapshot: &ateapi.Snapshot{
				DurableSnapshot: &ateapi.SnapshotStorage{State: state},
			},
		},
	}
	f.tags[name] = tag
	return tag, nil
}

func (f *fakeControl) DeleteTag(_ context.Context, req *ateapi.DeleteTagRequest) (*ateapi.Tag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetTag().GetName()
	f.deletedTags = append(f.deletedTags, name)
	delete(f.tags, name)
	return &ateapi.Tag{}, nil
}

func (f *fakeControl) ListActors(_ context.Context, _ *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*ateapi.Actor, 0, len(f.actors))
	for _, a := range f.actors {
		out = append(out, a)
	}
	return &ateapi.ListActorsResponse{Actors: out}, nil
}

func (f *fakeControl) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := req.GetActor()
	name := a.GetMetadata().GetName()
	stored := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: a.GetMetadata().GetAtespace(),
			Name:     name,
			Uid:      "uid-" + name,
		},
		ActorTemplate: a.GetActorTemplate(),
		SourceTag:     a.GetSourceTag(),
	}
	f.actors[name] = stored
	f.createdActors = append(f.createdActors, stored)
	return stored, nil
}

func (f *fakeControl) CreateActorEgressPolicy(_ context.Context, req *ateapi.CreateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.egressPolicies[req.GetActor().GetName()] = req.GetEgressPolicy()
	return req.GetEgressPolicy(), nil
}

func (f *fakeControl) ResumeActor(_ context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumeCalls++
	if f.resumeErrFn != nil {
		if err := f.resumeErrFn(req.GetActor().GetName(), f.resumeCalls); err != nil {
			return nil, err
		}
		return &ateapi.ResumeActorResponse{Resumed: true}, nil
	}
	if f.resumeFailCount > 0 {
		f.resumeFailCount--
		return nil, status.Error(codes.ResourceExhausted, "no worker has room for the actor")
	}
	return &ateapi.ResumeActorResponse{Resumed: true}, nil
}

func (f *fakeControl) GetActor(_ context.Context, req *ateapi.GetActorRequest) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetActor().GetName()
	f.getActorCalls[name]++
	actor, ok := f.actors[name]
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	if f.actorDurableAfter > 0 {
		st := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
		if f.getActorCalls[name] >= f.actorDurableAfter {
			st = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		}
		actor.Status = &ateapi.ActorStatus{
			LastAssignedGeneration: 2,
			Snapshots: []*ateapi.Snapshot{
				{
					Generation:      2,
					DurableSnapshot: &ateapi.SnapshotStorage{State: st},
				},
			},
		}
	}
	return actor, nil
}

func (f *fakeControl) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendedActors = append(f.suspendedActors, req)
	return &ateapi.SuspendActorResponse{}, nil
}

func (f *fakeControl) DeleteActor(_ context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := req.GetActor().GetName()
	f.deletedActors = append(f.deletedActors, name)
	delete(f.actors, name)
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

func readyTemplate(name, uid string, created time.Time) *ateapi.ActorTemplate {
	return &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Name: name, Uid: uid, CreateTime: timestamppb.New(created)},
		Status: &ateapi.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
				GoldenTag: &ateapi.ObjectRef{Name: "golden-" + name},
			},
		},
	}
}

func TestFormatAndParseTagName(t *testing.T) {
	now := time.Unix(1797978000, 0).UTC()
	name, err := FormatTagName("bazel-rbe-t-", 3, "ABCDEF0123456789abcdef0123456789abcdef01", now)
	if err != nil {
		t.Fatalf("FormatTagName: %v", err)
	}
	if name != "bazel-rbe-t-3-abcdef012345-1797978000" {
		t.Fatalf("unexpected tag name %q", name)
	}
	gen, rev12, ts, ok := ParseTagName("bazel-rbe-t-", name)
	if !ok || gen != 3 || rev12 != "abcdef012345" || ts != 1797978000 {
		t.Fatalf("ParseTagName mismatch: gen=%d rev12=%q ts=%d ok=%v", gen, rev12, ts, ok)
	}
	if _, err := FormatTagName(strings.Repeat("a", 50), 1, "abcdef012345", now); err == nil {
		t.Fatal("expected error when tag name exceeds 63 chars")
	}
}

func TestReconcilerColdIncrementalNoopRebaseAndSafePrune(t *testing.T) {
	baseTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	fake.tagCompleteAfter = 2

	var warmCalls int
	var statusPolls int
	var lastWarmRev string
	var lastWarmEnv map[string]string
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			warmCalls++
			statusPolls = 0
			var body struct {
				Revision string            `json:"revision"`
				Env      map[string]string `json:"env"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			lastWarmRev = body.Revision
			lastWarmEnv = body.Env
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"ok":true,"status":"running"}`))
		case "/warm/status":
			statusPolls++
			w.WriteHeader(http.StatusOK)
			if statusPolls == 1 {
				_, _ = w.Write([]byte(`{"ok":true,"status":"running"}`))
			} else {
				_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
			}
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.GitURL = "https://github.com/example/repo.git"
	cfg.ExtraEnv = map[string]string{"CACHE_URL": "grpc://cache.ci.svc.cluster.local:50051"}
	cfg.HTTPEgress = []substrate.HTTPEgressRule{{Hostnames: []string{"cache.ci.svc.cluster.local"}, Ports: []int32{50051}}}
	cfg.KeepTags = 2
	cfg.MaxChainDepth = 2
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	currentRev := "111111111111aaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	currentTime := baseTime.Add(time.Minute)
	rec.resolveRevision = func(context.Context) (string, error) { return currentRev, nil }
	rec.nowFn = func() time.Time { return currentTime }

	// 1. Day-0 cold start -> gen 1 from base template (no SourceTag).
	res1, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run #1: %v", err)
	}
	if res1.Skipped || !res1.Rebased || res1.Generation != 1 || res1.ParentTag != "" {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if warmCalls != 1 || lastWarmRev != currentRev || lastWarmEnv["CACHE_URL"] != cfg.ExtraEnv["CACHE_URL"] {
		t.Fatalf("unexpected warm call: calls=%d rev=%q env=%+v", warmCalls, lastWarmRev, lastWarmEnv)
	}
	if len(fake.suspendedActors) != 1 || fake.suspendedActors[0].GetOptions().GetMode() != ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		t.Fatalf("expected asynchronous suspend, got %+v", fake.suspendedActors)
	}
	if len(fake.actors) != 0 {
		t.Fatalf("expected maintenance and verify actors deleted, remaining: %+v", fake.actors)
	}

	// 2. Same revision -> idempotent no-op.
	currentTime = currentTime.Add(time.Minute)
	res2, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run #2: %v", err)
	}
	if !res2.Skipped || warmCalls != 1 {
		t.Fatalf("expected no-op skip, got res2=%+v warmCalls=%d", res2, warmCalls)
	}

	// 3. New revision -> incremental gen 2 from res1.TagName!
	currentRev = "222222222222bbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	currentTime = currentTime.Add(time.Minute)
	res3, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run #3: %v", err)
	}
	if res3.Skipped || res3.Rebased || res3.Generation != 2 || res3.ParentTag != res1.TagName {
		t.Fatalf("expected incremental gen 2 from %s, got %+v", res1.TagName, res3)
	}

	// Pin res1.TagName with an existing unresumed actor so safe pruning MUST skip deleting it.
	fake.actors["gh-runner-pinned"] = &ateapi.Actor{
		Metadata:  &ateapi.ResourceMetadata{Atespace: "ci-runners", Name: "gh-runner-pinned"},
		SourceTag: &ateapi.ObjectRef{Atespace: "ci-runners", Name: res1.TagName},
	}

	// 4. Another new revision hits MaxChainDepth=2 -> clean rebase back to gen 1,
	// and res1.TagName must NOT be deleted while referenced by gh-runner-pinned.
	currentRev = "333333333333cccccccccccccccccccccccccccc"
	currentTime = currentTime.Add(time.Minute)
	res4, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run #4: %v", err)
	}
	if !res4.Rebased || res4.Generation != 1 || res4.ParentTag != "" {
		t.Fatalf("expected clean rebase gen 1 at MaxChainDepth, got %+v", res4)
	}
	if _, stillExists := fake.tags[res1.TagName]; !stillExists {
		t.Fatalf("tag %s was pruned even though actor gh-runner-pinned still references it", res1.TagName)
	}

	// Unpin actor and run a no-op -> res1.TagName is now safely pruned.
	delete(fake.actors, "gh-runner-pinned")
	res5, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run #5: %v", err)
	}
	if !res5.Skipped {
		t.Fatalf("expected skip on Run #5, got %+v", res5)
	}
	if _, stillExists := fake.tags[res1.TagName]; stillExists {
		t.Fatalf("expected unreferenced old tag %s to be pruned", res1.TagName)
	}
}

func TestReconcilerNeverTagsOnWarmFailureAndCleansUpOnVerifyFailure(t *testing.T) {
	baseTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}

	warmStatus := http.StatusInternalServerError
	healthzBody := `{"ok":true,"runner_started":true}`
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			w.WriteHeader(warmStatus)
			_, _ = w.Write([]byte(`{"ok":false,"error":"boom"}`))
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(healthzBody))
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "deadbeef1234567890"
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Warm failure must NOT suspend, must NOT create a tag, and MUST delete maint actor.
	if _, err := rec.Run(context.Background()); err == nil {
		t.Fatal("expected error when /warm returns 500")
	}
	if len(fake.suspendedActors) != 0 || len(fake.createdTags) != 0 || len(fake.actors) != 0 {
		t.Fatalf("warm failure leaked state: suspended=%d tags=%d actors=%d",
			len(fake.suspendedActors), len(fake.createdTags), len(fake.actors))
	}

	// 2. Warm succeeds but verify reports tainted runner_started=true -> new tag MUST be deleted.
	warmStatus = http.StatusOK
	if _, err := rec.Run(context.Background()); err == nil {
		t.Fatal("expected error when verify reports runner_started=true")
	}
	if len(fake.tags) != 0 || len(fake.deletedTags) != 1 {
		t.Fatalf("expected broken tag deleted after verify failure, remaining=%d deleted=%v", len(fake.tags), fake.deletedTags)
	}
}

func pktLine(s string) string {
	return string([]byte{
		hexDigit((len(s) + 4) >> 12),
		hexDigit((len(s) + 4) >> 8),
		hexDigit((len(s) + 4) >> 4),
		hexDigit(len(s) + 4),
	}) + s
}

func hexDigit(n int) byte {
	const digits = "0123456789abcdef"
	return digits[n&0xf]
}

func TestResolveRemoteGitHeadSmartHTTP(t *testing.T) {
	wantSHA := "0123456789abcdef0123456789abcdef01234567"
	var gotUser, gotPass string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/org/repo.git/info/refs" || r.URL.Query().Get("service") != "git-upload-pack" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		gotUser, gotPass, _ = r.BasicAuth()
		payload := pktLine("# service=git-upload-pack\n") + "0000" +
			pktLine(wantSHA+" HEAD\x00multi_ack thin-pack\n") +
			pktLine(wantSHA+" refs/heads/main\n") +
			"0000"
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	got, err := resolveRemoteGitHead(context.Background(), srv.URL+"/org/repo.git", "main", "x-access-token", "tok123")
	if err != nil {
		t.Fatalf("resolveRemoteGitHead: %v", err)
	}
	if got != wantSHA {
		t.Fatalf("want %s, got %s", wantSHA, got)
	}
	if gotUser != "x-access-token" || gotPass != "tok123" {
		t.Fatalf("unexpected basic auth %q:%q", gotUser, gotPass)
	}
}

func TestResumeActorRetriesResourceExhausted(t *testing.T) {
	baseTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	fake.resumeFailCount = 2

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "abcdef0123456789"
	cfg.PollInterval = time.Millisecond
	cfg.ScheduleTimeout = 2 * time.Second
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("expected retry to succeed after transient ResourceExhausted: %v", err)
	}
	if res.Generation != 1 || fake.resumeCalls != 4 {
		// 2 failed + 1 succeeded maint resume + 1 verify resume = 4
		t.Fatalf("unexpected result=%+v resumeCalls=%d", res, fake.resumeCalls)
	}
}

func TestReconcileWaitsForAsyncDurableUploadBeforeCreateTag(t *testing.T) {
	baseTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	fake.actorDurableAfter = 3

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "abcdef0123456789"
	cfg.PollInterval = time.Millisecond
	cfg.SuspendTimeout = 2 * time.Second
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.Generation != 1 {
		t.Fatalf("expected generation 1, got %d", res.Generation)
	}
	if fake.createTagBeforeReady {
		t.Fatal("CreateTag was called before maintenance actor durable snapshot reached COMPLETED")
	}
	if len(fake.createdActors) == 0 || fake.getActorCalls[fake.createdActors[0].GetMetadata().GetName()] != 3 {
		t.Fatalf("expected 3 GetActor polls before CreateTag, got %+v", fake.getActorCalls)
	}
}

func TestVerifyTagRestoreRetriesOnceOnTransientRestoreTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{
			name: "grpc_deadline_exceeded",
			err:  status.Error(codes.DeadlineExceeded, "CallAteletRestore: context deadline exceeded"),
		},
		{
			name: "grpc_internal_wrapped_deadline",
			err:  status.Error(codes.Internal, "CallAteletRestore: context deadline exceeded"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
			fake := newFakeControl()
			fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
			verifyAttempts := 0
			fake.resumeErrFn = func(actorName string, _ int) error {
				if strings.HasPrefix(actorName, "tag-refresh-v-") {
					verifyAttempts++
					if verifyAttempts == 1 {
						return tc.err
					}
				}
				return nil
			}

			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/warm":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
				case "/healthz":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
				}
			}))
			defer router.Close()

			conn := startFakeControl(t, fake)
			cfg := DefaultConfig()
			cfg.Atespace = "ci-runners"
			cfg.TemplatePrefix = "ci-runner-gs-"
			cfg.TagPrefix = "ci-runner-t-"
			cfg.Revision = "abcdef0123456789"
			cfg.PollInterval = time.Millisecond
			cfg.AllowInsecure = true

			rec, err := New(cfg, conn, router.URL, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := rec.Run(context.Background())
			if err != nil {
				t.Fatalf("expected verify retry to succeed and preserve tag: %v", err)
			}
			if res.Generation != 1 || res.TagName == "" {
				t.Fatalf("unexpected result: %+v", res)
			}
			if verifyAttempts != 2 {
				t.Fatalf("expected 2 verify restore attempts, got %d", verifyAttempts)
			}
			if len(fake.deletedTags) != 0 || len(fake.tags) != 1 {
				t.Fatalf("expected verified tag preserved, tags=%d deletedTags=%v", len(fake.tags), fake.deletedTags)
			}
			if len(fake.actors) != 0 || len(fake.deletedActors) != 3 {
				// 1 maint actor + 2 verify actors (timed-out attempt 1 + succeeding attempt 2)
				t.Fatalf("expected all actors cleaned up, remaining=%d deleted=%v", len(fake.actors), fake.deletedActors)
			}
		})
	}
}

func TestVerifyTagRestoreCleansUpTagAfterExhaustedRestoreTimeouts(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	verifyAttempts := 0
	fake.resumeErrFn = func(actorName string, _ int) error {
		if strings.HasPrefix(actorName, "tag-refresh-v-") {
			verifyAttempts++
			return status.Error(codes.DeadlineExceeded, "CallAteletRestore: context deadline exceeded")
		}
		return nil
	}

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "abcdef0123456789"
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Run(context.Background()); err == nil {
		t.Fatal("expected error when both verify restore attempts time out")
	}
	if verifyAttempts != maxRestoreAttempts {
		t.Fatalf("expected %d verify attempts, got %d", maxRestoreAttempts, verifyAttempts)
	}
	if len(fake.tags) != 0 || len(fake.deletedTags) != 1 {
		t.Fatalf("expected tag cleaned up after exhausted verify retries, tags=%d deleted=%v", len(fake.tags), fake.deletedTags)
	}
	if len(fake.actors) != 0 {
		t.Fatalf("expected all actors deleted, remaining=%+v", fake.actors)
	}
}

func TestMaintenanceActorRetriesOnceOnTransientRestoreTimeout(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	maintAttempts := 0
	fake.resumeErrFn = func(actorName string, _ int) error {
		if !strings.HasPrefix(actorName, "tag-refresh-v-") {
			maintAttempts++
			if maintAttempts == 1 {
				return status.Error(codes.DeadlineExceeded, "CallAteletRestore: context deadline exceeded")
			}
		}
		return nil
	}

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/warm":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"status":"succeeded"}`))
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true,"runner_started":false}`))
		}
	}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "abcdef0123456789"
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := rec.Run(context.Background())
	if err != nil {
		t.Fatalf("expected maintenance actor retry to succeed: %v", err)
	}
	if res.Generation != 1 || maintAttempts != 2 {
		t.Fatalf("unexpected res=%+v maintAttempts=%d", res, maintAttempts)
	}
	if len(fake.egressPolicies) != 2 {
		t.Fatalf("expected egress policy attached to both maintenance actor attempts, got %d", len(fake.egressPolicies))
	}
	if len(fake.actors) != 0 || len(fake.deletedActors) != 3 {
		// 2 maint actors + 1 verify actor
		t.Fatalf("expected all actors deleted, remaining=%d deleted=%v", len(fake.actors), fake.deletedActors)
	}
}

func TestNonTransientRestoreErrorDoesNotRetry(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fake := newFakeControl()
	fake.templates = []*ateapi.ActorTemplate{readyTemplate("ci-runner-gs-v1", "tpl-uid-1", baseTime)}
	fake.resumeErrFn = func(string, int) error {
		return status.Error(codes.PermissionDenied, "forbidden")
	}

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer router.Close()

	conn := startFakeControl(t, fake)
	cfg := DefaultConfig()
	cfg.Atespace = "ci-runners"
	cfg.TemplatePrefix = "ci-runner-gs-"
	cfg.TagPrefix = "ci-runner-t-"
	cfg.Revision = "abcdef0123456789"
	cfg.PollInterval = time.Millisecond
	cfg.AllowInsecure = true

	rec, err := New(cfg, conn, router.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Run(context.Background()); err == nil {
		t.Fatal("expected PermissionDenied error")
	}
	if fake.resumeCalls != 1 || len(fake.createdActors) != 1 || len(fake.actors) != 0 {
		t.Fatalf("expected single attempt without retry, resumeCalls=%d created=%d remaining=%d",
			fake.resumeCalls, len(fake.createdActors), len(fake.actors))
	}
}

func TestIsTransientRestoreTimeout(t *testing.T) {
	liveCtx := context.Background()
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"nil", liveCtx, nil, false},
		{"deadline_exceeded", liveCtx, status.Error(codes.DeadlineExceeded, "CallAteletRestore: context deadline exceeded"), true},
		{"aborted", liveCtx, status.Error(codes.Aborted, "conflict"), true},
		{"wrapped_deadline", liveCtx, fmt.Errorf("resume: %w", status.Error(codes.DeadlineExceeded, "timeout")), true},
		{"internal_deadline_msg", liveCtx, status.Error(codes.Internal, "CallAteletRestore: context deadline exceeded"), true},
		{"unknown_deadline_msg", liveCtx, status.Error(codes.Unknown, "CallAteletRestore: context deadline exceeded"), true},
		{"internal_other", liveCtx, status.Error(codes.Internal, "boom"), false},
		{"permission_denied", liveCtx, status.Error(codes.PermissionDenied, "denied"), false},
		{"local_deadline_live_parent", liveCtx, context.DeadlineExceeded, true},
		{"canceled_parent", canceledCtx, status.Error(codes.DeadlineExceeded, "CallAteletRestore: context deadline exceeded"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isTransientRestoreTimeout(tc.ctx, tc.err); got != tc.want {
				t.Fatalf("isTransientRestoreTimeout(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
