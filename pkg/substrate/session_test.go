package substrate

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

type sessionControl struct {
	fakeControl
	resumeErrs   []error // consumed before a resume succeeds
	suspendModes []ateapi.DurabilityMode
}

func (f *sessionControl) ResumeActor(ctx context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	if len(f.resumeErrs) > 0 {
		err := f.resumeErrs[0]
		f.resumeErrs = f.resumeErrs[1:]
		return nil, err
	}
	return f.fakeControl.ResumeActor(ctx, req)
}

func (f *sessionControl) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	f.suspendModes = append(f.suspendModes, req.GetOptions().GetMode())
	return &ateapi.SuspendActorResponse{}, nil
}

func sessionClient(t *testing.T, fake ateapi.ControlServer, h http.HandlerFunc) *Client {
	t.Helper()
	router := httptest.NewServer(h)
	t.Cleanup(router.Close)
	client, err := NewClient(startFakeControl(t, fake), router.URL, nil, ClientConfig{
		Atespace:            "ci-runners",
		TemplatePref:        "ci-runner-gs-",
		ActorPrefix:         "remote-",
		AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestCreateSessionActorWaitsForCapacityAndAgent(t *testing.T) {
	fake := &sessionControl{resumeErrs: []error{status.Error(codes.ResourceExhausted, "no worker")}}
	var calls atomic.Int32
	client := sessionClient(t, fake, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" || r.Header.Get(targetActorHeader) != "ci-runners/remote-1" {
			t.Errorf("unexpected request %s for %q", r.URL.Path, r.Header.Get(targetActorHeader))
		}
		if calls.Add(1) < 3 {
			http.Error(w, "no route yet", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"ok":true,"meta":{"revision":"abc123"}}`)
	})
	info, err := client.CreateSessionActor(context.Background(), "remote-1", SeedRef{TemplateName: "tpl", SourceTag: "tag-1"})
	if err != nil {
		t.Fatal(err)
	}
	if want := (SessionActorInfo{Name: "remote-1", UID: "uid-remote-1", SourceTag: "tag-1", Revision: "abc123"}); info != want {
		t.Fatalf("got %+v, want %+v", info, want)
	}
	if fake.createdSourceTags["remote-1"] != "tag-1" || fake.egressPolicies["remote-1"] == nil || len(fake.deletedActors) != 0 {
		t.Fatalf("unexpected control calls: %+v", fake)
	}
	if err := client.SuspendSessionActor(context.Background(), "remote-1"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fake.suspendModes, []ateapi.DurabilityMode{ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS}) {
		t.Fatalf("suspend modes %v", fake.suspendModes)
	}
}

func TestCreateSessionActorRollsBack(t *testing.T) {
	for name, tc := range map[string]struct {
		resumeErr error
		status    int
		body      string
	}{
		"resume fails":     {resumeErr: status.Error(codes.Internal, "boom")},
		"router forbids":   {status: http.StatusForbidden, body: "SPIFFE ID not allowed"},
		"tainted snapshot": {status: http.StatusOK, body: `{"ok":true,"exec_used":true}`},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &sessionControl{}
			if tc.resumeErr != nil {
				fake.resumeErrs = []error{tc.resumeErr}
			}
			client := sessionClient(t, fake, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			if _, err := client.CreateSessionActor(context.Background(), "remote-1", SeedRef{TemplateName: "tpl"}); err == nil {
				t.Fatal("expected an error")
			}
			if fake.deletedUIDs["remote-1"] != "uid-remote-1" {
				t.Fatalf("actor was not deleted: %v", fake.deletedUIDs)
			}
		})
	}
}

func TestExecCallsThroughRouter(t *testing.T) {
	var polls atomic.Int32
	client := sessionClient(t, &fakeControl{}, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(targetActorHeader) != "ci-runners/remote-1" {
			t.Errorf("target = %q", r.Header.Get(targetActorHeader))
		}
		switch r.Method + " " + r.URL.RequestURI() {
		case "POST /exec":
			body, _ := io.ReadAll(r.Body)
			if string(body) != "payload" || r.Header.Get("Content-Type") != "multipart/x" {
				t.Errorf("body=%q type=%q", body, r.Header.Get("Content-Type"))
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"ok":true,"exec_id":"e1"}`)
		case "GET /exec/e1/logs?offset=4&wait=20":
			if polls.Add(1) == 1 {
				http.Error(w, "upstream reset", http.StatusBadGateway)
				return
			}
			_, _ = io.WriteString(w, `{"ok":true,"chunks":[{"stream":"out","b64":"aGk="}],"next_offset":5,"done":true,"exit_code":3}`)
		case "POST /exec/e1/cancel":
			_, _ = io.WriteString(w, `{"ok":true,"done":true}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"ok":false,"error":"unknown exec_id"}`)
		}
	})
	ctx := context.Background()
	id, err := client.StartExec(ctx, "remote-1", "multipart/x", strings.NewReader("payload"))
	if err != nil || id != "e1" {
		t.Fatalf("StartExec = %q, %v", id, err)
	}
	// Only the caller retries, so that it can limit the time of all attempts.
	if _, err := client.PollExecLogs(ctx, "remote-1", id, 4, time.Minute); HTTPStatus(err) != http.StatusBadGateway || polls.Load() != 1 {
		t.Fatalf("first poll: %v after %d requests", err, polls.Load())
	}
	// The wait is capped.
	res, err := client.PollExecLogs(ctx, "remote-1", id, 4, time.Minute)
	if err != nil || !res.Done || res.ExitCode != 3 || res.NextOffset != 5 || string(res.Chunks[0].Data) != "hi" {
		t.Fatalf("PollExecLogs = %+v, %v", res, err)
	}
	if err := client.CancelExec(ctx, "remote-1", id); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PollExecLogs(ctx, "remote-1", "gone", 0, 0); HTTPStatus(err) != http.StatusNotFound || !strings.Contains(err.Error(), "unknown exec_id") {
		t.Fatalf("unknown exec: %v", err)
	}
}

// TestStartExecProvesWhatItCan checks which failures allow the caller to start a command again.
func TestStartExecProvesWhatItCan(t *testing.T) {
	hijack := func(w http.ResponseWriter, response string) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = io.WriteString(conn, response)
		_ = conn.Close()
	}
	for name, tc := range map[string]struct {
		respond     func(w http.ResponseWriter)
		notAccepted bool
	}{
		"no such actor":     {func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) }, true},
		"bad gateway":       {func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadGateway) }, false},
		"unavailable":       {func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }, false},
		"gateway timeout":   {func(w http.ResponseWriter) { w.WriteHeader(http.StatusGatewayTimeout) }, false},
		"conflict":          {func(w http.ResponseWriter) { w.WriteHeader(http.StatusConflict) }, false},
		"malformed JSON":    {func(w http.ResponseWriter) { _, _ = io.WriteString(w, `{"ok":tr`) }, false},
		"no exec_id":        {func(w http.ResponseWriter) { _, _ = io.WriteString(w, `{"ok":true}`) }, false},
		"closed connection": {func(w http.ResponseWriter) { hijack(w, "") }, false},
		"cut response":      {func(w http.ResponseWriter) { hijack(w, "HTTP/1.1 202 Accepted\r\nContent-Length: 50\r\n\r\n{") }, false},
	} {
		var requests atomic.Int32
		client := sessionClient(t, &fakeControl{}, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			tc.respond(w)
		})
		// Hide the type of the reader, so that the transport cannot rewind the body.
		_, err := client.StartExec(t.Context(), "remote-1", "multipart/x", io.MultiReader(strings.NewReader("payload")))
		if err == nil || IsNotAccepted(err) != tc.notAccepted || requests.Load() != 1 {
			t.Errorf("%s: err = %v, IsNotAccepted = %v, requests = %d", name, err, IsNotAccepted(err), requests.Load())
		}
	}

	router := httptest.NewServer(http.NotFoundHandler())
	router.Close()
	client, err := NewClient(startFakeControl(t, &fakeControl{}), router.URL, nil, ClientConfig{
		Atespace: "a", TemplatePref: "t-", ActorPrefix: "r-", AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.StartExec(t.Context(), "remote-1", "multipart/x", strings.NewReader("x")); !IsNotAccepted(err) {
		t.Errorf("refused connection: %v", err)
	}
}

func TestResumeSessionActorLimitsCapacityWait(t *testing.T) {
	exhausted := status.Error(codes.ResourceExhausted, "no worker")
	fake := &sessionControl{resumeErrs: []error{exhausted, exhausted}}
	client := sessionClient(t, fake, func(http.ResponseWriter, *http.Request) {})
	if _, err := client.ResumeSessionActor(t.Context(), "remote-1", time.Millisecond); !IsResourceExhausted(err) {
		t.Fatalf("err = %v", err)
	}
	if len(fake.resumeErrs) != 1 {
		t.Errorf("%d resume calls, want 1", 2-len(fake.resumeErrs))
	}
}

// TestListActiveRunnersIgnoresParkedSessions covers a github controller that shares the
// atespace with a remote controller: a suspended session must not take runner capacity.
func TestListActiveRunnersIgnoresParkedSessions(t *testing.T) {
	const (
		running   = ateapi.ActorState_ACTOR_STATE_RUNNING
		suspended = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		pending   = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
		completed = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		byActor   = ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR
		byTag     = ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG
	)
	actor := func(state ateapi.ActorState, lastGen int32, snaps ...*ateapi.Snapshot) *ateapi.Actor {
		return &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Name: "remote-1", CreateTime: timestamppb.New(time.Now())},
			Status:   &ateapi.ActorStatus{State: state, LastAssignedGeneration: lastGen, Snapshots: snaps},
		}
	}
	snap := func(gen int32, owner ateapi.SnapshotOwner, state ateapi.SnapshotStorageState) *ateapi.Snapshot {
		return &ateapi.Snapshot{Generation: gen, Owner: owner, DurableSnapshot: &ateapi.SnapshotStorage{State: state}}
	}
	for name, tc := range map[string]struct {
		actor *ateapi.Actor
		want  int
	}{
		"running session":             {actor(running, 1, snap(1, byActor, completed)), 1},
		"new actor waits for resume":  {actor(suspended, 0, snap(1, byTag, completed)), 1},
		"snapshot still uploading":    {actor(suspended, 2, snap(1, byActor, completed), snap(2, byActor, pending)), 1},
		"parked session":              {actor(suspended, 2, snap(2, byActor, completed)), 0},
		"generation without snapshot": {actor(suspended, 2), 1},
	} {
		client, err := NewClient(startFakeControl(t, &fakeControl{actors: []*ateapi.Actor{tc.actor}}), "http://unused", nil, ClientConfig{
			Atespace: "ci-runners", TemplatePref: "ci-runner-gs-", ActorPrefix: "gh-", AllowInsecureRouter: true,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		state, err := client.ListActiveRunners(context.Background())
		if err != nil || state.ExternalActive != tc.want {
			t.Errorf("%s: ExternalActive = %d (%v), want %d", name, state.ExternalActive, err, tc.want)
		}
		// The github controller must never delete a session of its sibling.
		if len(state.Exited) != 0 || len(state.Active) != 0 {
			t.Errorf("%s: a foreign actor is listed as a runner: %+v", name, state)
		}
	}
}

// TestListActiveRunnersExcludesNestedPrefix covers a CI controller whose actor prefix is also the
// start of the session prefix. Without the exclusion, it would adopt running sessions as jobs and
// delete suspended ones.
func TestListActiveRunnersExcludesNestedPrefix(t *testing.T) {
	old := timestamppb.New(time.Now().Add(-time.Hour))
	actor := func(name string, state ateapi.ActorState) *ateapi.Actor {
		return &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Name: name, CreateTime: old},
			Status:   &ateapi.ActorStatus{State: state},
		}
	}
	fake := &fakeControl{actors: []*ateapi.Actor{
		actor("ci-1", ateapi.ActorState_ACTOR_STATE_RUNNING),
		actor("ci-2", ateapi.ActorState_ACTOR_STATE_SUSPENDED),
		actor("ci-remote-1", ateapi.ActorState_ACTOR_STATE_RUNNING),
		actor("ci-remote-2", ateapi.ActorState_ACTOR_STATE_SUSPENDED),
	}}
	cfg := ClientConfig{
		Atespace: "a", TemplatePref: "t-", ActorPrefix: "ci-", ExcludeActorPrefix: "ci-remote-", AllowInsecureRouter: true,
	}
	client, err := NewClient(startFakeControl(t, fake), "http://unused", nil, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := client.ListActiveRunners(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := state.Active["ci-1"]; !ok || len(state.Active) != 1 || len(state.Exited) != 1 || state.Exited[0].Name != "ci-2" || state.ExternalActive != 1 {
		t.Errorf("got active=%v exited=%v external=%d", state.Active, state.Exited, state.ExternalActive)
	}

	cfg.ExcludeActorPrefix = "ci-"
	if _, err := NewClient(nil, "http://unused", nil, cfg, nil); err == nil {
		t.Error("expected an exclusion of the whole actor prefix to be rejected")
	}
}

func TestFetchFileChunk(t *testing.T) {
	const content = "0123456789"
	info := execapi.FileInfo{Size: 10, SHA256: strings.Repeat("a", 64), Mode: 0o755}
	var respond http.HandlerFunc
	client := sessionClient(t, &fakeControl{}, func(w http.ResponseWriter, r *http.Request) { respond(w, r) })
	fetch := func(start, end int64, ifMatch string, zstd bool) (FileChunkResponse, error) {
		return client.FetchFileChunk(context.Background(), "remote-1", "a b/ü?.txt", start, end, ifMatch, zstd)
	}
	part := func(contentRange, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			info.SetHeaders(w.Header())
			w.Header().Set("Content-Range", contentRange)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, body)
		}
	}

	respond = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/files" || r.URL.Query().Get("path") != "a b/ü?.txt" || r.Header.Get(targetActorHeader) != "ci-runners/remote-1" ||
			r.Header.Get("Range") != "bytes=8-15" || r.Header.Get("If-Match") != `"x"` || !execapi.AcceptsZstd(r.Header) {
			t.Errorf("request %s %v", r.URL, r.Header)
		}
		info.SetHeaders(w.Header())
		w.Header().Set("Content-Range", "bytes 8-9/10")
		w.Header().Set("Content-Encoding", "zstd")
		w.WriteHeader(http.StatusPartialContent)
		enc, err := execapi.NewZstdWriter(w)
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = io.WriteString(enc, content[8:])
		_ = enc.Close()
	}
	if got, err := fetch(8, 15, `"x"`, true); err != nil || string(got.Data) != "89" || got.FileInfo != info {
		t.Errorf("got %+v, %v", got, err)
	}

	for name, bad := range map[string]http.HandlerFunc{
		"other range": part("bytes 0-3/10", "0123"),
		"short body":  part("bytes 2-5/10", "23"),
		"long body":   part("bytes 2-5/10", "234567"),
		"whole file": func(w http.ResponseWriter, _ *http.Request) {
			info.SetHeaders(w.Header())
			_, _ = io.WriteString(w, content)
		},
		"no file headers": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "2345") },
		"broken zstd body": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "zstd")
			part("bytes 2-5/10", "2345")(w, r)
		},
	} {
		respond = bad
		if got, err := fetch(2, 5, "", true); err == nil {
			t.Errorf("%s: got %+v", name, got)
		}
	}
	for _, r := range [][2]int64{{-1, 5}, {5, 4}, {0, maxFileChunk}} {
		if _, err := fetch(r[0], r[1], "", false); err == nil {
			t.Errorf("range %v was accepted", r)
		}
	}

	respond = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(execapi.HeaderFileType, execapi.FileTypeDirectory)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"ok":false,"error":"path is a directory"}`)
	}
	var refused *HTTPStatusError
	if _, err := fetch(0, 5, "", false); !errors.As(err, &refused) || !refused.FromAgent || !refused.IsDirectory || refused.StatusCode != 400 {
		t.Errorf("directory: %v", err)
	}
	respond = http.NotFound
	if _, err := fetch(0, 5, "", false); !errors.As(err, &refused) || refused.FromAgent || refused.StatusCode != 404 {
		t.Errorf("old agent: %v", err)
	}
}

func TestListFiles(t *testing.T) {
	client := sessionClient(t, &fakeControl{}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/files/list" || r.URL.Query().Get("path") != "a/**" {
			t.Errorf("request %s", r.URL)
		}
		_, _ = io.WriteString(w, `{"ok":true,"files":[{"path":"a/b","size":3,"mode":"0644"}]}`)
	})
	got, err := client.ListFiles(context.Background(), "remote-1", "a/**")
	if err != nil || !slices.Equal(got.Files, []execapi.FileEntry{{Path: "a/b", Size: 3, Mode: "0644"}}) {
		t.Errorf("got %+v, %v", got, err)
	}
}
