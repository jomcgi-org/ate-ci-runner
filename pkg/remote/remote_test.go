package remote

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// fakeRuntime is an in-memory cluster. A command "hang" runs until it is cancelled, "exit N"
// exits with N, and every other command prints itself.
type fakeRuntime struct {
	mu        sync.Mutex
	seed      substrate.SeedRef
	seedErr   error
	actors    map[string]*substrate.ActorInfo // Suspended and Deleting mark the state
	calls     []string                        // "create a tag", "resume a", "suspend a", "delete a", "cancel a"
	starts    []execapi.Meta
	running   map[string]execapi.Meta // actor -> command
	resumeErr error
	createErr error
	deleteErr error
	cancelErr error
	startErrs []error // consumed by the next StartExec calls
	pollErrs  []error
	busyPods  map[string]struct{}
	names     map[string]string // actor name -> short stable name
	files     map[string]fakeFile
	listed    []string // if set, the answer to every ListFiles
	fetches   []fetch
	peak      int // most actors that held a worker at the same time

	// Hooks, called without the lock. A non-nil error fails the call.
	onCreate  func()
	onSuspend func(ctx context.Context) error
	onStart   func(ctx context.Context) error // before the agent accepts the command
	onStarted func(ctx context.Context) error // after the agent accepted the command
	onPoll    func(ctx context.Context, wait time.Duration) (substrate.ExecLogsResponse, error)
	onFetch   func(ctx context.Context, f fetch) error
}

// hook returns a hook function that a test can change while the controller runs.
func hook[F any](f *fakeRuntime, get func() F) F {
	f.mu.Lock()
	defer f.mu.Unlock()
	return get()
}

func (f *fakeRuntime) notePeakLocked() {
	n := 0
	for _, a := range f.actors {
		if !a.Suspended {
			n++
		}
	}
	f.peak = max(f.peak, n)
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{
		seed:    substrate.SeedRef{TemplateName: "tpl", SourceTag: "tag-1"},
		actors:  map[string]*substrate.ActorInfo{},
		running: map[string]execapi.Meta{},
		names:   map[string]string{},
	}
}

func (f *fakeRuntime) short(actor string) string {
	if f.names[actor] == "" {
		f.names[actor] = "a" + strconv.Itoa(len(f.names)+1)
	}
	return f.names[actor]
}

func (f *fakeRuntime) log(op, actor string, extra ...string) {
	f.calls = append(f.calls, strings.Join(append([]string{op, f.short(actor)}, extra...), " "))
}

// take returns the calls since the last take.
func (f *fakeRuntime) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

func (f *fakeRuntime) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeRuntime) ActiveSeed(context.Context) (substrate.SeedRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seed, f.seedErr
}

func (f *fakeRuntime) CreateSessionActor(_ context.Context, name string, seed substrate.SeedRef) (substrate.SessionActorInfo, error) {
	if fn := hook(f, func() func() { return f.onCreate }); fn != nil {
		fn()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log("create", name, seed.SourceTag)
	if f.createErr != nil {
		return substrate.SessionActorInfo{}, f.createErr
	}
	f.actors[name] = &substrate.ActorInfo{Name: name, UID: "uid-" + name, SourceTag: seed.SourceTag}
	f.notePeakLocked()
	return substrate.SessionActorInfo{Name: name, UID: "uid-" + name, SourceTag: seed.SourceTag, Revision: "rev-" + seed.SourceTag}, nil
}

func (f *fakeRuntime) ResumeSessionActor(_ context.Context, name string, _ time.Duration) (substrate.HealthzInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log("resume", name)
	if f.resumeErr != nil {
		return substrate.HealthzInfo{}, f.resumeErr
	}
	f.actors[name].Suspended = false
	f.notePeakLocked()
	return substrate.HealthzInfo{OK: true}, nil
}

func (f *fakeRuntime) SuspendSessionActor(ctx context.Context, name string) error {
	if fn := hook(f, func() func(context.Context) error { return f.onSuspend }); fn != nil {
		if err := fn(ctx); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log("suspend", name)
	f.actors[name].Suspended = true
	return nil
}

func (f *fakeRuntime) DeleteRunner(_ context.Context, name, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log("delete", name)
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if a := f.actors[name]; a != nil && uid != "" && a.UID != uid {
		return fmt.Errorf("wrong uid %q for %s", uid, name)
	}
	delete(f.actors, name)
	return nil
}

func (f *fakeRuntime) ListActiveRunners(context.Context) (substrate.ClusterState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	state := substrate.ClusterState{Active: map[string]substrate.ActorInfo{}, BusyWorkerPods: map[string]struct{}{"pod-1": {}}}
	for name, a := range f.actors {
		if a.Suspended || a.Deleting {
			state.Exited = append(state.Exited, *a)
		} else {
			state.Active[name] = *a
		}
	}
	return state, nil
}

func (f *fakeRuntime) ProtectBusyWorkers(_ context.Context, pods map[string]struct{}) error {
	f.set(func() { f.busyPods = pods })
	return nil
}

func (f *fakeRuntime) StartExec(ctx context.Context, name, contentType string, body io.Reader) (string, error) {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "fake-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	req, err := execapi.ReadRequest(multipart.NewReader(body, params["boundary"]), dir)
	if err != nil {
		return "", err
	}
	if fn := hook(f, func() func(context.Context) error { return f.onStart }); fn != nil {
		if err := fn(ctx); err != nil {
			return "", err
		}
	}
	if err := f.accept(name, req.Meta); err != nil {
		return "", err
	}
	if fn := hook(f, func() func(context.Context) error { return f.onStarted }); fn != nil {
		if err := fn(ctx); err != nil {
			return "", err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return "exec-" + strconv.Itoa(len(f.starts)), nil
}

func (f *fakeRuntime) accept(name string, meta execapi.Meta) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.startErrs) > 0 {
		err := f.startErrs[0]
		f.startErrs = f.startErrs[1:]
		return err
	}
	if a := f.actors[name]; a == nil || a.Suspended {
		return &substrate.HTTPStatusError{StatusCode: http.StatusNotFound, Message: "no actor"}
	}
	f.starts = append(f.starts, meta)
	f.running[name] = meta
	return nil
}

func (f *fakeRuntime) PollExecLogs(ctx context.Context, name, _ string, offset int, wait time.Duration) (substrate.ExecLogsResponse, error) {
	if fn := hook(f, func() func(context.Context, time.Duration) (substrate.ExecLogsResponse, error) { return f.onPoll }); fn != nil {
		return fn(ctx, wait)
	}
	f.mu.Lock()
	if len(f.pollErrs) > 0 {
		err := f.pollErrs[0]
		f.pollErrs = f.pollErrs[1:]
		f.mu.Unlock()
		return substrate.ExecLogsResponse{}, err
	}
	meta := f.running[name]
	f.mu.Unlock()
	switch meta.Command[0] {
	case "hang":
		<-ctx.Done()
		return substrate.ExecLogsResponse{}, ctx.Err()
	case "exit":
		code, _ := strconv.Atoi(meta.Command[1])
		return substrate.ExecLogsResponse{Done: true, ExitCode: code, DurationMS: 5}, nil
	}
	// An empty poll, one chunk for each stream, and then the end.
	switch offset {
	case 0:
		return substrate.ExecLogsResponse{NextOffset: 1}, nil
	case 1:
		return substrate.ExecLogsResponse{NextOffset: 3, Chunks: []execapi.Chunk{
			{Stream: "out", Data: []byte(strings.Join(meta.Command, " "))}, {Stream: "err", Data: []byte("E")},
		}}, nil
	default:
		return substrate.ExecLogsResponse{NextOffset: offset, Done: true}, nil
	}
}

func (f *fakeRuntime) CancelExec(_ context.Context, name, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log("cancel", name)
	return f.cancelErr
}

type harness struct {
	t   *testing.T
	rt  *fakeRuntime
	c   *Controller
	m   *controller.Metrics
	srv *httptest.Server
	now time.Time
	mu  sync.Mutex
}

func newHarness(t *testing.T, change func(*Config)) *harness {
	t.Helper()
	h := &harness{t: t, rt: newFakeRuntime(), m: controller.NewMetricsWithIdentity("ns", "pool", "space", "remote"), now: time.Now()}
	cfg := DefaultConfig()
	cfg.ActorPrefix = "remote-"
	cfg.AllowUnauthenticated = true
	cfg.PodProtector = h.rt
	if change != nil {
		change(&cfg)
	}
	c, err := New(cfg, h.rt, h.m, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.now = func() time.Time {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.now
	}
	h.c = c
	h.srv = httptest.NewServer(c.Handler())
	t.Cleanup(h.srv.Close)
	return h
}

func (h *harness) advance(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.now = h.now.Add(d)
}

func (h *harness) request(id string, meta execapi.Meta) *http.Request {
	h.t.Helper()
	body, err := execapi.NewBody(meta, "", "")
	if err != nil {
		h.t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, h.srv.URL+"/v1/sessions/"+id+"/exec", body)
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", body.ContentType)
	return req
}

func (h *harness) post(ctx context.Context, id string, meta execapi.Meta) *http.Response {
	h.t.Helper()
	resp, err := http.DefaultClient.Do(h.request(id, meta).WithContext(ctx))
	if err != nil {
		h.t.Fatal(err)
	}
	return resp
}

// exec runs a command and returns all frames. The last one is the exit frame.
func (h *harness) exec(id string, meta execapi.Meta) []execapi.Frame {
	h.t.Helper()
	resp := h.post(context.Background(), id, meta)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		h.t.Fatalf("exec = %d %s", resp.StatusCode, msg)
	}
	var frames []execapi.Frame
	for dec := json.NewDecoder(resp.Body); ; {
		var f execapi.Frame
		if err := dec.Decode(&f); err != nil {
			break
		}
		frames = append(frames, f)
	}
	if last := frames[len(frames)-1]; last.Type != execapi.FrameExit || last.Code == nil {
		h.t.Fatalf("no exit frame: %+v", frames)
	}
	return frames
}

// hang starts a command that runs until the returned function disconnects the client.
func (h *harness) hang(id string) (disconnect func()) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.t.Cleanup(cancel)
	resp := h.post(ctx, id, execapi.Meta{Command: []string{"hang"}})
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("hang = %d", resp.StatusCode)
	}
	h.waitState(id, StateExecuting)
	return func() {
		cancel()
		resp.Body.Close()
	}
}

func (h *harness) state(id string) State {
	h.c.mu.Lock()
	defer h.c.mu.Unlock()
	if s := h.c.sessions[sessionKey{id: id}]; s != nil {
		return s.state
	}
	return ""
}

func (h *harness) waitState(id string, want State) {
	h.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); h.state(id) != want; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			h.t.Fatalf("session %s is %q, want %q", id, h.state(id), want)
		}
	}
}

func (h *harness) wantCalls(want ...string) {
	h.t.Helper()
	if got := h.rt.take(); !slices.Equal(got, want) {
		h.t.Errorf("runtime calls = %q, want %q", got, want)
	}
}

func (h *harness) metrics() string {
	rr := httptest.NewRecorder()
	h.m.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rr.Body.String()
}

func echo(args ...string) execapi.Meta {
	return execapi.Meta{Command: append([]string{"echo"}, args...)}
}

func TestExecStreamsFramesAndReusesActor(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.ExtraEnv = map[string]string{"A": "default", "B": "default"}
		c.DefaultWorkDir = "/tmp/runner-work"
	})
	meta := echo("hi")
	meta.Env = map[string]string{"B": "request"}
	meta.BaseSHA = "base1"
	frames := h.exec("s1", meta)
	var got []string
	for _, f := range frames {
		got = append(got, f.Type+":"+f.Message+string(f.Data))
	}
	if want := []string{"status:forking warm runner from tag tag-1", "ping:", "out:echo hi", "err:E", "exit:"}; !slices.Equal(got, want) {
		t.Fatalf("frames = %q, want %q", got, want)
	}
	if env := h.rt.starts[0].Env; env["A"] != "default" || env["B"] != "request" || h.rt.starts[0].WorkDir != "/tmp/runner-work" {
		t.Errorf("forwarded meta = %+v", h.rt.starts[0])
	}
	h.wantCalls("create a1 tag-1")

	frames = h.exec("s1", execapi.Meta{Command: []string{"exit", "3"}})
	if last := frames[len(frames)-1]; *last.Code != 3 || last.DurationMS != 5 || !strings.HasPrefix(frames[0].Message, "reusing warm runner remote-") {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls()

	resp, err := http.Get(h.srv.URL + "/v1/sessions/s1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var one struct {
		Session   map[string]any `json:"session"`
		ActiveTag string         `json:"active_source_tag"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&one)
	if one.ActiveTag != "tag-1" || one.Session["state"] != "running" || one.Session["seed_revision"] != "rev-tag-1" || one.Session["base_sha"] != "base1" {
		t.Errorf("session = %+v", one)
	}
	body := h.metrics()
	for _, want := range []string{
		`ate_ci_runner_actors_active{atespace="space",pool="pool",pool_namespace="ns",scale_set="remote"} 1`,
		`ate_ci_runner_remote_sessions{atespace="space",pool="pool",pool_namespace="ns",scale_set="remote",state="running"} 1`,
		`ate_ci_runner_remote_exec_total{atespace="space",pool="pool",pool_namespace="ns",result="succeeded",scale_set="remote"} 1`,
		`ate_ci_runner_remote_exec_total{atespace="space",pool="pool",pool_namespace="ns",result="failed",scale_set="remote"} 1`,
		// The runner controller of the atespace reports the session as an external actor.
		`ate_ci_runner_external_actors_active{atespace="space",pool="pool",pool_namespace="ns",scale_set="remote"} 0`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing metric %s", want)
		}
	}
}

func TestInvalidation(t *testing.T) {
	for _, tc := range []struct {
		policy  InvalidatePolicy
		tag     string
		base    string
		fresh   bool
		wantNew bool
	}{
		{InvalidateAlways, "tag-1", "base2", false, false},
		{InvalidateAlways, "tag-2", "base1", false, true},
		{InvalidateAlways, "", "base1", false, false}, // the tags could not be listed
		{InvalidateOnRebase, "tag-2", "base1", false, false},
		{InvalidateOnRebase, "tag-2", "", false, false},
		{InvalidateOnRebase, "tag-1", "base2", false, false},
		{InvalidateOnRebase, "tag-2", "base2", false, true},
		{InvalidateNever, "tag-2", "base2", false, false},
		{InvalidateNever, "tag-1", "base1", true, true},
	} {
		h := newHarness(t, func(c *Config) { c.InvalidateOnNewTag = tc.policy })
		first := echo("1")
		first.BaseSHA = "base1"
		h.exec("s1", first)
		h.rt.set(func() { h.rt.seed.SourceTag = tc.tag })
		second := echo("2")
		second.BaseSHA, second.ForceFresh = tc.base, tc.fresh
		h.exec("s1", second)
		want := []string{"create a1 tag-1"}
		if tc.wantNew {
			want = append(want, "delete a1", "create a2 "+tc.tag)
		}
		if got := h.rt.take(); !slices.Equal(got, want) {
			t.Errorf("%+v: calls = %q, want %q", tc, got, want)
		}
		if h.rt.starts[1].ForceFresh {
			t.Errorf("%+v: force_fresh was forwarded to the agent", tc)
		}
	}
}

func TestInvalidationWithoutTagsFollowsTemplate(t *testing.T) {
	h := newHarness(t, nil)
	h.rt.seed.SourceTag = ""
	h.exec("s1", echo("1"))
	h.exec("s1", echo("2"))
	h.rt.set(func() { h.rt.seed.TemplateName = "tpl-2" })
	h.exec("s1", echo("3"))
	h.wantCalls("create a1 ", "delete a1", "create a2 ")
}

func TestCapacitySuspendsLeastRecentlyUsedAndRejectsWhenBusy(t *testing.T) {
	h := newHarness(t, nil)
	for _, id := range []string{"s1", "s2", "s3"} {
		h.exec(id, echo(id))
		h.advance(time.Second)
	}
	if h.state("s1") != StateSuspended || h.state("s2") != StateRunning || h.state("s3") != StateRunning {
		t.Fatalf("states: %s %s %s", h.state("s1"), h.state("s2"), h.state("s3"))
	}
	h.wantCalls("create a1 tag-1", "create a2 tag-1", "suspend a1", "create a3 tag-1")

	// Back to the suspended one: it resumes and pushes out the next.
	frames := h.exec("s1", echo("again"))
	if !strings.HasPrefix(frames[1].Message, "resuming suspended runner") {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls("suspend a2", "resume a1")

	h.hang("s1")
	h.hang("s3")
	resp := h.post(context.Background(), "s4", echo("x"))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "5" {
		t.Errorf("at capacity: %d Retry-After=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if h.state("s4") != "" {
		t.Error("a rejected request left a session behind")
	}
	for method, path := range map[string]string{http.MethodPost: "/v1/sessions/s1/exec", http.MethodDelete: "/v1/sessions/s1"} {
		if method == http.MethodPost {
			resp = h.post(context.Background(), "s1", echo("x"))
		} else {
			req, _ := http.NewRequest(method, h.srv.URL+path, nil)
			resp, _ = http.DefaultClient.Do(req)
		}
		if resp.StatusCode != http.StatusConflict {
			t.Errorf("%s on a busy session = %d, want 409", method, resp.StatusCode)
		}
		resp.Body.Close()
	}
}

func TestSuspendedLimit(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive, c.MaxSuspended = 1, 1 })
	for _, id := range []string{"s1", "s2", "s3"} {
		h.exec(id, echo(id))
		h.advance(time.Second)
	}
	h.wantCalls("create a1 tag-1", "suspend a1", "create a2 tag-1", "suspend a2", "delete a1", "create a3 tag-1")

	h = newHarness(t, func(c *Config) { c.MaxActive, c.MaxSuspended = 1, 0 })
	h.exec("s1", echo("1"))
	h.exec("s2", echo("2"))
	h.wantCalls("create a1 tag-1", "delete a1", "create a2 tag-1")
}

func TestRecoversFromLostActor(t *testing.T) {
	gone := &substrate.HTTPStatusError{StatusCode: http.StatusNotFound, Message: "gone"}
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.exec("s1", echo("1"))
	h.rt.set(func() { h.rt.startErrs = []error{gone} })
	frames := h.exec("s1", echo("2"))
	if last := frames[len(frames)-1]; *last.Code != 0 {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls("create a1 tag-1", "delete a1", "create a2 tag-1")

	// A resume that fails forks too.
	h.exec("s2", echo("other"))
	h.rt.set(func() { h.rt.resumeErr = errors.New("snapshot is gone") })
	h.exec("s1", echo("3"))
	h.wantCalls("suspend a2", "create a3 tag-1", "suspend a3", "resume a2", "delete a2", "create a4 tag-1")

	// Two failures in a row end the session with an error.
	h.rt.set(func() { h.rt.startErrs = []error{gone, gone} })
	frames = h.exec("s1", echo("4"))
	if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "too old for remote exec") {
		t.Errorf("last = %+v", last)
	}
	h.wantCalls("delete a4", "create a5 tag-1", "delete a5")
	if h.state("s1") != "" {
		t.Errorf("state = %s", h.state("s1"))
	}
}

func TestRequestErrorOfAgentKeepsSession(t *testing.T) {
	h := newHarness(t, nil)
	h.exec("s1", echo("1"))
	h.rt.set(func() {
		h.rt.startErrs = []error{&substrate.HTTPStatusError{StatusCode: http.StatusBadRequest, Message: "env key is reserved"}}
	})
	frames := h.exec("s1", echo("2"))
	if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "reserved") {
		t.Errorf("last = %+v", last)
	}
	h.wantCalls("create a1 tag-1")
	if h.state("s1") != StateRunning {
		t.Errorf("state = %s", h.state("s1"))
	}
}

func TestFullWorkerPoolKeepsSuspendedSession(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.exec("s1", echo("1"))
	h.exec("s2", echo("2"))
	h.wantCalls("create a1 tag-1", "suspend a1", "create a2 tag-1")
	h.rt.set(func() {
		h.rt.resumeErr = fmt.Errorf("resume: %w", status.Error(codes.ResourceExhausted, "no worker"))
		h.rt.createErr = h.rt.resumeErr
	})
	frames := h.exec("s1", echo("3"))
	h.wantCalls("suspend a2", "resume a1", "create a3 tag-1", "delete a3")
	if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra || last.Error == "" {
		t.Errorf("last = %+v", last)
	}
	if h.state("s1") != StateSuspended {
		t.Errorf("state = %q, want the warm session kept", h.state("s1"))
	}
	if !strings.Contains(h.metrics(), `reason="worker_pool",scale_set="remote"} 1`) {
		t.Error("worker pool exhaustion is not counted")
	}
	h.rt.set(func() { h.rt.resumeErr, h.rt.createErr = nil, nil })
	if frames := h.exec("s1", echo("4")); *frames[len(frames)-1].Code != 0 {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls("resume a1")
}

func TestSuspendedSessionForksWhenNoWorkerIsFree(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.exec("s1", echo("1"))
	h.exec("s2", echo("2"))
	h.rt.take()
	h.rt.set(func() {
		h.rt.resumeErr = fmt.Errorf("resume: %w", status.Error(codes.ResourceExhausted, "no worker"))
		// A sweep must not take the suspended actor for an orphan while the fork starts.
		h.rt.onCreate = func() { h.c.Reap(context.Background()) }
	})
	if frames := h.exec("s1", echo("3")); *frames[len(frames)-1].Code != 0 {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls("suspend a2", "resume a1", "create a3 tag-1", "delete a1")
	if len(h.rt.actors) != 2 {
		t.Errorf("actors = %v, want the new one and the one of s2", h.rt.actors)
	}
}

func TestClientDisconnectCancelsExec(t *testing.T) {
	h := newHarness(t, nil)
	disconnect := h.hang("s1")
	disconnect()
	h.waitState("s1", StateRunning)
	h.wantCalls("create a1 tag-1", "cancel a1")

	// If the command may still run, the actor must not be used again.
	h.rt.set(func() { h.rt.cancelErr = errors.New("unreachable") })
	disconnect = h.hang("s1")
	disconnect()
	h.waitState("s1", "")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		h.rt.mu.Lock()
		left := len(h.rt.actors)
		h.rt.mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("actor was not deleted")
		}
	}
	h.wantCalls("cancel a1", "delete a1")
}

func TestPollFailures(t *testing.T) {
	h := newHarness(t, nil)
	h.rt.pollErrs = []error{errors.New("connection reset")}
	if frames := h.exec("s1", echo("1")); *frames[len(frames)-1].Code != 0 {
		t.Errorf("a transient failure ended the exec: %+v", frames)
	}
	h.rt.set(func() {
		h.rt.pollErrs = []error{&substrate.HTTPStatusError{StatusCode: http.StatusNotFound, Message: "unknown exec_id"}}
	})
	frames := h.exec("s1", echo("2"))
	if last := frames[len(frames)-1]; *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, "lost the session runner") {
		t.Errorf("last = %+v", last)
	}
	h.wantCalls("create a1 tag-1", "delete a1")
}

func TestReapLifecycle(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	h.exec("s1", echo("1"))
	h.exec("s2", echo("2"))
	h.advance(time.Minute)
	h.c.Reap(ctx)
	h.wantCalls("create a1 tag-1", "create a2 tag-1")
	if _, ok := h.rt.busyPods["pod-1"]; !ok {
		t.Error("busy worker pods are not protected")
	}

	// Idle sessions are suspended after IdleSuspend.
	h.advance(2 * time.Minute)
	h.c.Reap(ctx)
	if calls := h.rt.take(); len(calls) != 2 || h.state("s1") != StateSuspended || h.state("s2") != StateSuspended {
		t.Errorf("calls = %q", calls)
	}

	// A new tag removes suspended sessions of the old one only after StaleSuspendedTTL.
	h.rt.set(func() { h.rt.seed.SourceTag = "tag-2" })
	h.c.Reap(ctx)
	h.wantCalls()
	h.advance(7 * time.Minute)
	h.c.Reap(ctx)
	if calls := h.rt.take(); len(calls) != 2 || h.state("s1") != "" {
		t.Errorf("calls = %q", calls)
	}

	// SessionTTL applies without a new tag, and a failed delete is repeated.
	h.exec("s3", echo("3"))
	h.advance(4 * time.Minute)
	h.c.Reap(ctx)
	h.advance(26 * time.Minute)
	h.rt.set(func() { h.rt.deleteErr = errors.New("timeout") })
	h.c.Reap(ctx)
	h.rt.set(func() { h.rt.deleteErr = nil })
	h.c.Reap(ctx)
	h.wantCalls("create a3 tag-2", "suspend a3", "delete a3", "delete a3")
	if len(h.rt.actors) != 0 {
		t.Errorf("actors left: %v", h.rt.actors)
	}
}

func TestReapReconcilesWithCluster(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	h.exec("lost", echo("1"))
	h.hang("busy")
	h.advance(time.Second)
	h.rt.set(func() {
		h.rt.actors["remote-orphan"] = &substrate.ActorInfo{Name: "remote-orphan", UID: "u"}
		h.rt.actors["remote-parked"] = &substrate.ActorInfo{Name: "remote-parked", UID: "u", Suspended: true}
		for name := range h.rt.actors {
			if h.rt.names[name] == "a1" {
				delete(h.rt.actors, name)
			}
		}
	})
	h.rt.take()
	h.c.Reap(ctx)
	if h.state("lost") != "" || h.state("busy") != StateExecuting {
		t.Errorf("states: lost=%q busy=%q", h.state("lost"), h.state("busy"))
	}
	h.rt.mu.Lock()
	defer h.rt.mu.Unlock()
	if len(h.rt.actors) != 1 || h.rt.actors["remote-orphan"] != nil || h.rt.actors["remote-parked"] != nil {
		t.Errorf("actors = %v, want only the busy one", h.rt.actors)
	}
}

func TestDeleteAndErrors(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir()) // the check for leftovers must not see other processes
	h := newHarness(t, func(c *Config) { c.MaxBodyBytes = 2048 })
	h.exec("s1", echo("1"))
	h.wantCalls("create a1 tag-1")
	do := func(method, path string) int {
		req, _ := http.NewRequest(method, h.srv.URL+path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/v1/sessions", 200},
		{http.MethodGet, "/v1/sessions/none", 404},
		{http.MethodGet, "/v1/sessions/-bad", 400},
		{http.MethodDelete, "/v1/sessions/none", 404},
		{http.MethodDelete, "/v1/sessions/s1", 200},
		{http.MethodDelete, "/v1/sessions/s1", 404},
		{http.MethodPost, "/v1/sessions/s1/exec", 400}, // no multipart body
	} {
		if got := do(tc.method, tc.path); got != tc.want {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.path, got, tc.want)
		}
	}
	h.wantCalls("delete a1")

	for name, tc := range map[string]struct {
		id   string
		meta execapi.Meta
		want int
	}{
		"bad id":     {".x", echo("1"), 400},
		"long id":    {strings.Repeat("a", 65), echo("1"), 400},
		"no command": {"s1", execapi.Meta{}, 400},
		"bad path":   {"s1", execapi.Meta{Command: []string{"x"}, DeletedFiles: []string{"../x"}}, 400},
		"too large":  {"s1", echo(strings.Repeat("x", 4096)), 413},
	} {
		resp := h.post(context.Background(), tc.id, tc.meta)
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: %d, want %d", name, resp.StatusCode, tc.want)
		}
	}
	h.rt.set(func() { h.rt.seedErr = errors.New("no ready template") })
	resp := h.post(context.Background(), "s1", echo("1"))
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("no seed: %d, want 503", resp.StatusCode)
	}
	if left, _ := filepath.Glob(filepath.Join(os.TempDir(), "ate-remote-*")); len(left) != 0 {
		t.Errorf("temporary uploads left: %v", left)
	}
}

func TestAuthentication(t *testing.T) {
	if _, err := New(Config{}, newFakeRuntime(), nil, nil); err == nil {
		t.Error("an empty config was accepted")
	}
	cfg := DefaultConfig()
	cfg.ActorPrefix = "remote-"
	cfg.SecretDir = t.TempDir()
	if _, err := New(cfg, newFakeRuntime(), nil, nil); err == nil {
		t.Fatal("must fail closed without a secret")
	}
	for name, value := range map[string]string{"token": "tok", "hmac-secret": "key"} {
		if err := os.WriteFile(filepath.Join(cfg.SecretDir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	h := newHarness(t, func(c *Config) { c.AllowUnauthenticated, c.SecretDir = false, cfg.SecretDir })

	body, err := execapi.NewBody(echo("1"), "", "")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(body)
	ts := time.Now().UTC().Format(time.RFC3339)
	const path = "/v1/sessions/s1/exec"
	signed := func(delivery, sig string) map[string]string {
		return map[string]string{"X-Timestamp": ts, "X-Delivery-Id": delivery, "X-Signature-256": sig}
	}
	good := webhook.ComputeSignature("key", http.MethodPost, path, ts, "d1", raw)
	for _, tc := range []struct {
		name    string
		headers map[string]string
		want    int
	}{
		{"none", nil, 401},
		{"wrong token", map[string]string{"Authorization": "Bearer nope"}, 401},
		{"token", map[string]string{"Authorization": "Bearer tok"}, 200},
		{"wrong signature", signed("d1", webhook.ComputeSignature("other", http.MethodPost, path, ts, "d1", raw)), 401},
		{"signature of another body", signed("d1", webhook.ComputeSignature("key", http.MethodPost, path, ts, "d1", nil)), 401},
		{"signature", signed("d1", good), 200},
		{"replay", signed("d1", good), 409},
		{"web page", map[string]string{"Authorization": "Bearer tok", "Origin": "https://evil.example"}, 403},
		{"rebound web page", map[string]string{"Authorization": "Bearer tok", "Sec-Fetch-Site": "same-origin"}, 403},
	} {
		req, _ := http.NewRequest(http.MethodPost, h.srv.URL+path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", body.ContentType)
		for k, v := range tc.headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}
	resp, err := http.Get(h.srv.URL + "/v1/sessions")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("list without credentials = %d", resp.StatusCode)
	}
}

func TestShutdownCancelsAndDeletes(t *testing.T) {
	h := newHarness(t, nil)
	h.srv.Close()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- h.c.serve(ctx, lis) }()
	h.srv.URL = "http://" + lis.Addr().String()
	h.exec("idle", echo("1"))
	resp := h.post(context.Background(), "busy", execapi.Meta{Command: []string{"hang"}})
	defer resp.Body.Close()
	h.waitState("busy", StateExecuting)
	stop()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	var last string
	for sc := bufio.NewScanner(resp.Body); sc.Scan(); {
		last = sc.Text()
	}
	if !strings.Contains(last, `"type":"exit"`) || !strings.Contains(last, "cancelled") {
		t.Errorf("last frame = %s", last)
	}
	if len(h.rt.actors) != 0 || !slices.Contains(h.rt.calls, "cancel a2") {
		t.Errorf("actors = %v, calls = %q", h.rt.actors, h.rt.calls)
	}
}

func TestConcurrentSessionsStayWithinLimits(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive, c.MaxSuspended = 2, 2 })
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			resp := h.post(context.Background(), "s"+strconv.Itoa(i%5), echo("x"))
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			switch resp.StatusCode {
			case http.StatusOK, http.StatusConflict, http.StatusTooManyRequests:
			default:
				t.Errorf("status %d", resp.StatusCode)
			}
			h.c.Reap(context.Background())
		})
	}
	wg.Wait()
	h.c.Reap(context.Background())
	active, suspended := 0, 0
	h.c.mu.Lock()
	for _, s := range h.c.sessions {
		switch s.state {
		case StateRunning:
			active++
		case StateSuspended:
			suspended++
		default:
			t.Errorf("session %s is stuck in %s", s.id, s.state)
		}
	}
	tracked := len(h.c.sessions)
	h.c.mu.Unlock()
	if active > 2 || suspended > 2 || tracked != len(h.rt.actors) {
		t.Errorf("active=%d suspended=%d tracked=%d actors=%d", active, suspended, tracked, len(h.rt.actors))
	}
}
