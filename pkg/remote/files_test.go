package remote

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

type fakeFile struct {
	content io.ReaderAt
	info    execapi.FileInfo
}

// fetch is one call of FetchFileChunk.
type fetch struct {
	name       string
	start, end int64
	ifMatch    string
}

func randomBytes(n int) []byte {
	data := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{7}).Read(data)
	return data
}

func fileOf(content io.ReaderAt, size int64, mode fs.FileMode) fakeFile {
	digest := sha256.New()
	_, _ = io.Copy(digest, io.NewSectionReader(content, 0, size))
	return fakeFile{content, execapi.FileInfo{Size: size, SHA256: hex.EncodeToString(digest.Sum(nil)), Mode: mode}}
}

func textFile(content string, mode fs.FileMode) fakeFile {
	return fileOf(strings.NewReader(content), int64(len(content)), mode)
}

func agentRefusal(status int, msg string) error {
	return &substrate.HTTPStatusError{StatusCode: status, Message: msg, FromAgent: true}
}

func (f *fakeRuntime) FetchFileChunk(ctx context.Context, actor, name string, start, end int64, ifMatch string, _ bool) (substrate.FileChunkResponse, error) {
	call := fetch{name, start, end, ifMatch}
	f.mu.Lock()
	f.fetches = append(f.fetches, call)
	if a := f.actors[actor]; a == nil || a.Suspended {
		f.mu.Unlock()
		return substrate.FileChunkResponse{}, errors.New("the actor is not running")
	}
	f.mu.Unlock()
	if fn := hook(f, func() func(context.Context, fetch) error { return f.onFetch }); fn != nil {
		if err := fn(ctx, call); err != nil {
			return substrate.FileChunkResponse{}, err
		}
	}
	f.mu.Lock()
	file, ok := f.files[name]
	f.mu.Unlock()
	switch {
	case !ok:
		return substrate.FileChunkResponse{}, agentRefusal(http.StatusNotFound, "no such file in the workspace")
	case ifMatch != "" && ifMatch != file.info.ETag():
		return substrate.FileChunkResponse{}, agentRefusal(http.StatusPreconditionFailed, "the file changed")
	}
	data := make([]byte, min(end+1, file.info.Size)-start)
	if _, err := file.content.ReadAt(data, start); err != nil && err != io.EOF {
		return substrate.FileChunkResponse{}, err
	}
	return substrate.FileChunkResponse{FileInfo: file.info, Data: data}, nil
}

func (f *fakeRuntime) ListFiles(_ context.Context, _, name string) (execapi.FileListResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	res := execapi.FileListResponse{OK: true}
	for _, name := range f.listed {
		res.Files = append(res.Files, execapi.FileEntry{Path: name, Mode: "0644"})
	}
	if f.listed != nil {
		return res, nil
	}
	for _, file := range slices.Sorted(maps.Keys(f.files)) {
		if ok, _ := path.Match(name, file); ok || strings.HasPrefix(file, name+"/") {
			info := f.files[file].info
			res.Files = append(res.Files, execapi.FileEntry{Path: file, Size: info.Size, Mode: execapi.FormatFileMode(info.Mode)})
		}
	}
	if res.Files == nil {
		return res, agentRefusal(http.StatusNotFound, "no file matches the pattern")
	}
	return res, nil
}

// session creates a session that has the files, and forgets the calls for that.
func (h *harness) session(id string, files map[string]fakeFile) {
	h.t.Helper()
	h.exec(id, echo("x"))
	h.rt.set(func() { h.rt.files = files })
	h.rt.take()
}

func (h *harness) get(path string, headers ...string) *http.Response {
	h.t.Helper()
	req, err := http.NewRequest(http.MethodGet, h.srv.URL+path, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Accept-Encoding", "identity")
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func (h *harness) wantStatus(path string, status int, body string) *http.Response {
	h.t.Helper()
	resp := h.get(path)
	got, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != status || !strings.Contains(string(got), body) {
		h.t.Errorf("GET %s = %d %s, want %d %q", path, resp.StatusCode, got, status, body)
	}
	return resp
}

func TestFileDownloadInChunks(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.fileChunkBytes = 3 << 20 })
	data := randomBytes(20 << 20)
	file := fileOf(bytes.NewReader(data), int64(len(data)), 0o755)
	h.session("s", map[string]fakeFile{"out/app": file, "empty": textFile("", 0o600)})

	resp := h.get("/v1/sessions/s/files?path=out/app")
	got, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(got, data) {
		t.Fatalf("status %d, %d bytes, %v", resp.StatusCode, len(got), err)
	}
	if info, err := execapi.ParseFileInfo(resp.Header); err != nil || info != file.info {
		t.Errorf("headers = %v (%v)", resp.Header, err)
	}
	if resp.ContentLength != int64(len(data)) || resp.Header.Get("Cache-Control") != "no-store" {
		t.Errorf("length %d, headers %v", resp.ContentLength, resp.Header)
	}
	want := []fetch{{"out/app", 0, 3<<20 - 1, ""}}
	for start := int64(3 << 20); start < 20<<20; start += 3 << 20 {
		want = append(want, fetch{"out/app", start, min(start+3<<20, 20<<20) - 1, file.info.ETag()})
	}
	if !slices.Equal(h.rt.fetches, want) {
		t.Errorf("chunks = %v, want %v", h.rt.fetches, want)
	}

	resp = h.get("/v1/sessions/s/files?path=out/app", "Accept-Encoding", "zstd")
	dec, err := execapi.NewZstdReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	if got, err := io.ReadAll(dec); err != nil || resp.Header.Get("Content-Encoding") != "zstd" || !bytes.Equal(got, data) {
		t.Errorf("zstd: %d bytes, %v, %v", len(got), err, resp.Header)
	}

	resp = h.get("/v1/sessions/s/files?path=empty", "Accept-Encoding", "zstd")
	if got, err := io.ReadAll(resp.Body); err != nil || len(got) != 0 || resp.ContentLength != 0 || resp.Header.Get(execapi.HeaderFileSize) != "0" {
		t.Errorf("empty file: %d bytes, %v, %v", len(got), err, resp.Header)
	}
	h.wantCalls() // the session was running, and stays
	h.waitState("s", StateRunning)
}

// repeated is a large content that needs little memory.
type repeated []byte

func (r repeated) ReadAt(p []byte, off int64) (int, error) {
	for n := 0; n < len(p); {
		n += copy(p[n:], r[(off+int64(n))%int64(len(r)):])
	}
	return len(p), nil
}

func TestLargeFileStreamsWithDefaultChunks(t *testing.T) {
	const size = 200<<20 + 12_345
	h := newHarness(t, nil)
	file := fileOf(repeated(randomBytes(1<<20+7)), size, 0o644)
	h.session("s", map[string]fakeFile{"large.bin": file})

	resp := h.get("/v1/sessions/s/files?path=large.bin")
	digest := sha256.New()
	if n, err := io.Copy(digest, resp.Body); err != nil || n != size {
		t.Fatalf("got %d bytes, %v", n, err)
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != file.info.SHA256 || got != resp.Header.Get(execapi.HeaderFileSHA256) {
		t.Errorf("digest = %s, header %s, want %s", got, resp.Header.Get(execapi.HeaderFileSHA256), file.info.SHA256)
	}
	if len(h.rt.fetches) != 26 {
		t.Errorf("%d chunks, want 26", len(h.rt.fetches))
	}
	for _, f := range h.rt.fetches {
		if f.end-f.start >= execapi.DefaultFileChunkBytes {
			t.Errorf("chunk %d-%d is too large", f.start, f.end)
		}
	}
}

func TestFileArchiveAndList(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.fileChunkBytes = 1000 })
	files := map[string]fakeFile{
		"dir/a.sh":      textFile("#!/bin/sh\n", 0o755),
		"dir/empty":     textFile("", 0o644),
		"dir/sub/b.txt": textFile(strings.Repeat("0123456789", 1234), 0o640),
		"other":         textFile("x", 0o644),
	}
	h.session("s", files)
	resp := h.get("/v1/sessions/s/files?path=dir&format=tar.zst")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/zstd" || resp.Header.Get(execapi.HeaderFileCount) != "3" {
		t.Fatalf("archive = %d %v", resp.StatusCode, resp.Header)
	}
	dec, err := execapi.NewZstdReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	var names []string
	for tr := tar.NewReader(dec); ; {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, hdr.Name)
		want := files[hdr.Name]
		digest := sha256.New()
		if _, err := io.Copy(digest, tr); err != nil {
			t.Fatal(err)
		}
		if hex.EncodeToString(digest.Sum(nil)) != want.info.SHA256 || fs.FileMode(hdr.Mode) != want.info.Mode || hdr.Typeflag != tar.TypeReg {
			t.Errorf("entry %+v", hdr)
		}
	}
	if want := []string{"dir/a.sh", "dir/empty", "dir/sub/b.txt"}; !slices.Equal(names, want) {
		t.Errorf("entries = %q, want %q", names, want)
	}

	var list execapi.FileListResponse
	if err := json.NewDecoder(h.get("/v1/sessions/s/files/list?path=dir/*").Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	if want := []execapi.FileEntry{{Path: "dir/a.sh", Size: 10, Mode: "0755"}, {Path: "dir/empty", Mode: "0644"}}; !list.OK || !slices.Equal(list.Files, want) {
		t.Errorf("list = %+v", list)
	}

	for _, query := range []string{"", "path=", "path=/etc/passwd", "path=../x", "path=.git/config", "path=a&path=b", "path=dir&format=zip", "path=dir&format=", "path=[a&format=tar.zst"} {
		h.wantStatus("/v1/sessions/s/files?"+query, http.StatusBadRequest, "error")
	}
	h.wantStatus("/v1/sessions/s/files/list?path=none*", http.StatusNotFound, "no file matches")
	h.wantStatus("/v1/sessions/s/files?path=none*&format=tar.zst", http.StatusNotFound, "no file matches")
}

func TestFileReadNeedsAnExistingIdleSession(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.wantStatus("/v1/sessions/none/files?path=f", http.StatusNotFound, "no such session")
	h.wantCalls()

	h.session("s", map[string]fakeFile{"f": textFile("content", 0o644)})
	h.c.mu.Lock()
	s := h.c.sessions[sessionKey{id: "s"}]
	h.c.mu.Unlock()
	if err := h.c.suspend(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	h.waitState("s", StateSuspended)
	h.rt.take()
	h.wantStatus("/v1/sessions/s/files?path=f", http.StatusOK, "content")
	h.wantCalls("resume a1")
	h.waitState("s", StateRunning)

	// No other command or download runs next to a download.
	started, finish := make(chan struct{}), make(chan struct{})
	h.rt.set(func() {
		h.rt.onFetch = func(context.Context, fetch) error {
			close(started)
			<-finish
			return nil
		}
	})
	done := make(chan string)
	go func() {
		resp, err := http.Get(h.srv.URL + "/v1/sessions/s/files?path=f")
		if err != nil {
			done <- err.Error()
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		done <- string(body)
	}()
	<-started
	h.wantStatus("/v1/sessions/s/files?path=f", http.StatusConflict, "running")
	if resp := h.post(context.Background(), "s", echo("x")); resp.StatusCode != http.StatusConflict {
		t.Errorf("exec during a download = %d", resp.StatusCode)
	}
	close(finish)
	if got := <-done; got != "content" {
		t.Errorf("download = %q", got)
	}
	h.rt.set(func() { h.rt.onFetch = nil })
	h.waitState("s", StateRunning)

	disconnect := h.hang("s")
	h.wantStatus("/v1/sessions/s/files?path=f", http.StatusConflict, "running")
	disconnect()
	h.waitState("s", StateRunning)
}

func TestFileReadOfSuspendedSessionWithoutWorker(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
	h.session("s", map[string]fakeFile{"f": textFile("content", 0o644)})
	h.hang("busy") // suspends s, which has the only slot
	h.waitState("s", StateSuspended)
	h.rt.take()
	resp := h.wantStatus("/v1/sessions/s/files?path=f", http.StatusTooManyRequests, "busy")
	if resp.Header.Get("Retry-After") == "" {
		t.Error("no Retry-After")
	}
	h.wantCalls()
	h.waitState("s", StateSuspended)
}

func TestFileReadKeepsSessionAfterFailedResume(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		calls []string
	}{
		"no worker": {fmt.Errorf("resume: %w", status.Error(codes.ResourceExhausted, "no worker")), []string{"resume a1"}},
		"other":     {errors.New("boom"), []string{"resume a1", "suspend a1"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil)
			h.session("s", map[string]fakeFile{"f": textFile("content", 0o644)})
			h.c.mu.Lock()
			s := h.c.sessions[sessionKey{id: "s"}]
			h.c.mu.Unlock()
			if err := h.c.suspend(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			h.rt.take()
			h.rt.set(func() { h.rt.resumeErr = tc.err })
			h.wantStatus("/v1/sessions/s/files?path=f", http.StatusServiceUnavailable, "resume")
			h.wantCalls(tc.calls...)
			h.waitState("s", StateSuspended)
			h.rt.set(func() { h.rt.resumeErr = nil })
			h.wantStatus("/v1/sessions/s/files?path=f", http.StatusOK, "content")
		})
	}
}

func TestFailedResumeForReadKeepsSlot(t *testing.T) {
	for name, deleteErr := range map[string]error{"deleted": nil, "deletion not confirmed": errors.New("control plane is down")} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(c *Config) { c.MaxActive = 1 })
			h.session("s", map[string]fakeFile{"f": textFile("content", 0o644)})
			h.c.mu.Lock()
			s := h.c.sessions[sessionKey{id: "s"}]
			h.c.mu.Unlock()
			if err := h.c.suspend(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			h.rt.take()
			h.rt.set(func() {
				h.rt.resumeErr, h.rt.deleteErr = errors.New("boom"), deleteErr
				h.rt.onSuspend = func(context.Context) error { return errors.New("checkpoint failed") }
			})
			h.wantStatus("/v1/sessions/s/files?path=f", http.StatusServiceUnavailable, "the session was deleted")
			h.wantCalls("resume a1", "delete a1")
			h.waitState("s", "")
			if deleteErr != nil {
				// The actor can occupy the only worker.
				h.c.mu.Lock()
				slots := h.c.doomedSlotsLocked()
				h.c.mu.Unlock()
				if slots != 1 {
					t.Errorf("%d slots are held, want 1", slots)
				}
				resp := h.post(t.Context(), "other", echo("x"))
				resp.Body.Close()
				if resp.StatusCode != http.StatusTooManyRequests {
					t.Errorf("exec with an undeleted actor = %d, want 429", resp.StatusCode)
				}
			}
			h.rt.set(func() { h.rt.resumeErr, h.rt.deleteErr, h.rt.onSuspend = nil, nil, nil })
			h.c.Reap(t.Context())
			if frames := h.exec("other", echo("x")); *frames[len(frames)-1].Code != 0 {
				t.Errorf("frames = %+v", frames)
			}
			if actors, _, peak := h.rt.counts(); actors != 1 || peak != 1 {
				t.Errorf("actors = %d, peak = %d, want 1", actors, peak)
			}
		})
	}
}

func TestFileReadIsBoundToTheExec(t *testing.T) {
	h := newHarness(t, nil)
	exec := func(meta execapi.Meta) string {
		t.Helper()
		frames := h.exec("s", meta)
		id := frames[len(frames)-1].ExecID
		if id == "" {
			t.Errorf("no exec ID: %+v", frames)
		}
		return id
	}
	first := exec(echo("1"))
	h.rt.set(func() { h.rt.files = map[string]fakeFile{"f": textFile("content", 0o644)} })
	const files, list = "/v1/sessions/s/files?path=f", "/v1/sessions/s/files/list?path=f"
	want := func(id string, status int) {
		t.Helper()
		for _, path := range []string{files, "/v1/sessions/s/files?path=*&format=tar.zst", "/v1/sessions/s/files/list?path=*"} {
			resp := h.wantStatus(path+"&if_exec="+id, status, "")
			if stale := resp.Header.Get(execapi.HeaderStaleExec) != ""; stale != (status == http.StatusConflict) {
				t.Errorf("%s: headers = %v", path, resp.Header)
			}
		}
	}
	want(first, http.StatusOK)
	second := exec(execapi.Meta{Command: []string{"exit", "3"}})
	want(first, http.StatusConflict)
	want(second, http.StatusOK)
	h.wantStatus(files+"&if_exec="+first, http.StatusConflict, "another command ran in this session since the exec finished")
	h.wantStatus(files, http.StatusOK, "content")

	// A cancelled command also changed the workspace, and a new runner has none of the files.
	h.hang("s")()
	h.waitState("s", StateRunning)
	want(second, http.StatusConflict)
	third := exec(echo("3"))
	fresh := echo("4")
	fresh.ForceFresh = true
	fourth := exec(fresh)
	want(third, http.StatusConflict)
	want(fourth, http.StatusOK)

	// A refused read does not resume the runner.
	h.c.mu.Lock()
	s := h.c.sessions[sessionKey{id: "s"}]
	h.c.mu.Unlock()
	if err := h.c.suspend(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	h.rt.take()
	want(third, http.StatusConflict)
	h.wantCalls()
	for _, bad := range []string{"&if_exec=", "&if_exec=" + fourth + "&if_exec=" + fourth} {
		h.wantStatus(files+bad, http.StatusBadRequest, "if_exec")
		h.wantStatus(list+bad, http.StatusBadRequest, "if_exec")
	}
	want(fourth, http.StatusOK)
}

func TestExecWaitsForTheEndOfAFileRead(t *testing.T) {
	h := newHarness(t, nil)
	h.exec("s", echo("1"))
	h.rt.take()
	h.rt.set(func() {
		h.rt.startErrs = []error{agentRefusal(http.StatusConflict, execapi.FileReadBusyMessage)}
	})
	if frames := h.exec("s", echo("2")); *frames[len(frames)-1].Code != 0 {
		t.Errorf("frames = %+v", frames)
	}
	h.wantCalls() // the session keeps its runner
}

func TestExecPersistentFileReadBusyPreservesSession(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.agentBusyTimeout = 20 * time.Millisecond })
	h.exec("s", echo("1"))
	h.rt.take()
	h.rt.set(func() {
		busy := agentRefusal(http.StatusConflict, execapi.FileReadBusyMessage)
		h.rt.startErrs = []error{busy, busy, busy}
	})
	frames := h.exec("s", echo("2"))
	last := frames[len(frames)-1]
	if last.Code == nil || *last.Code != execapi.ExitInfra || !strings.Contains(last.Error, execapi.FileReadBusyMessage) {
		t.Fatalf("frames = %+v, want infra error with busy message", frames)
	}
	// The runner was not deleted and stays usable once the file read ends.
	h.wantCalls()
	h.rt.set(func() { h.rt.startErrs = nil })
	if frames := h.exec("s", echo("3")); *frames[len(frames)-1].Code != 0 {
		t.Errorf("follow-up exec frames = %+v", frames)
	}
	h.wantCalls()
}

func TestExecStopsBusyRetryOnCallerCancel(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.agentBusyTimeout = 5 * time.Second })
	h.exec("s", echo("1"))
	h.rt.take()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var attempts atomic.Int32
	h.rt.set(func() {
		h.rt.onStart = func(context.Context) error {
			attempts.Add(1)
			cancel()
			return agentRefusal(http.StatusConflict, execapi.FileReadBusyMessage)
		}
	})
	body, err := execapi.NewBody(echo("2"), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+"/v1/sessions/s/exec", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", body.ContentType)
	resp, _ := h.srv.Client().Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	// Wait for the server handler to release the session.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		h.c.mu.Lock()
		s := h.c.sessions[sessionKey{id: "s"}]
		ready := s != nil && s.state == StateRunning
		h.c.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("start attempts after cancel = %d, want 1", got)
	}
	h.wantCalls() // the session keeps its runner
}

func TestFileReadIsOnlyForTheOwner(t *testing.T) {
	h := newHarness(t, perUser(func(c *Config) { c.AdminUsers = []string{"root"} }))
	h.mustExecAs("ada", "s")
	h.rt.set(func() { h.rt.files = map[string]fakeFile{"f": textFile("private", 0o644)} })
	for _, endpoint := range []string{"/v1/sessions/s/files", "/v1/sessions/s/files/list"} {
		for _, tc := range []struct {
			user, query string
			want        int
		}{
			{"ada", "?path=f", http.StatusOK},
			{"ada", "?path=f&owner=ada", http.StatusOK},
			{"bob", "?path=f", http.StatusNotFound}, // the session of this name that Bob would have
			{"bob", "?path=f&owner=ada", http.StatusForbidden},
			{"root", "?path=f", http.StatusNotFound},
			{"root", "?path=f&owner=ada", http.StatusForbidden},
			{"", "?path=f", http.StatusUnauthorized},
		} {
			code, body := h.call(http.MethodGet, endpoint+tc.query, as(tc.user))
			if code != tc.want || (tc.want != http.StatusOK && strings.Contains(body, "private")) {
				t.Errorf("%s %s%s = %d %s, want %d", tc.user, endpoint, tc.query, code, body, tc.want)
			}
		}
	}
	// An admin can still see the state of the session.
	if code, body := h.call(http.MethodGet, "/v1/sessions/s?owner=ada", as("root")); code != http.StatusOK {
		t.Errorf("admin = %d %s", code, body)
	}
}

func TestFileReadErrors(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.fileChunkBytes, c.pollFailureTimeout = 4, 300*time.Millisecond })
	h.session("s", map[string]fakeFile{"f": textFile("0123456789", 0o644)})
	fail := func(from int64, err error, times int) {
		h.rt.set(func() {
			h.rt.fetches = nil
			h.rt.onFetch = func(_ context.Context, f fetch) error {
				if f.start < from || times == 0 {
					return nil
				}
				times--
				return err
			}
		})
	}
	const url = "/v1/sessions/s/files?path=f"

	// The agent explains its refusals. Everything else is a gateway problem.
	directory := &substrate.HTTPStatusError{StatusCode: 400, Message: "path is a directory", FromAgent: true, IsDirectory: true}
	fail(0, directory, 1)
	if resp := h.wantStatus(url, http.StatusBadRequest, "directory"); resp.Header.Get(execapi.HeaderFileType) != execapi.FileTypeDirectory {
		t.Errorf("headers = %v", resp.Header)
	}
	fail(0, agentRefusal(http.StatusForbidden, "path resolves outside"), 1)
	h.wantStatus(url, http.StatusForbidden, "path resolves outside")
	fail(0, &substrate.HTTPStatusError{StatusCode: 404, Message: "404 page not found"}, 1)
	h.wantStatus(url, http.StatusBadGateway, "too old")
	fail(0, errors.New("connection reset"), -1)
	h.wantStatus(url, http.StatusBadGateway, "connection reset")

	// Short failures are repeated, also in the middle of a file.
	for _, from := range []int64{0, 4, 8} {
		fail(from, &substrate.HTTPStatusError{StatusCode: 503, Message: "no route"}, 1)
		h.wantStatus(url, http.StatusOK, "0123456789")
	}

	// After the first bytes, only a broken connection can say that the content is not complete.
	broken := func(name, url string) {
		t.Helper()
		for _, encoding := range []string{"identity", "zstd"} {
			resp := h.get(url, "Accept-Encoding", encoding)
			if got, err := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || err == nil {
				t.Errorf("%s, %s: status %d, body %q without an error", name, encoding, resp.StatusCode, got)
			}
			h.waitState("s", StateRunning)
		}
	}
	fail(4, errors.New("gone"), -1)
	broken("lost agent", url)
	broken("lost agent in an archive", url+"&format=tar.zst")
	fail(4, agentRefusal(http.StatusPreconditionFailed, "the file changed"), -1)
	broken("changed file", url)
	fail(0, nil, 0)
	h.rt.set(func() {
		wrong := textFile("0123456789", 0o644)
		wrong.info.SHA256 = strings.Repeat("0", 64)
		h.rt.files["f"] = wrong
	})
	broken("wrong digest", url)
	h.wantCalls() // a failed read does not cost the session
}

func TestFileListWithUnsafePathIsRefused(t *testing.T) {
	h := newHarness(t, nil)
	h.session("s", map[string]fakeFile{"../x": textFile("x", 0o644)})
	h.wantStatus("/v1/sessions/s/files?path=*%2F*&format=tar.zst", http.StatusBadGateway, "invalid file")
	h.wantStatus("/v1/sessions/s/files/list?path=*%2F*", http.StatusBadGateway, "invalid file")
}

func TestFileListOutsideTheRequestIsRefused(t *testing.T) {
	h := newHarness(t, nil)
	h.session("s", nil)
	for _, tc := range []struct {
		name string
		list []string
		want string // "" if the list is good
	}{
		{"dir", []string{"dir/a", "dir/b/c"}, ""},
		{"dir/", []string{"dir/a"}, ""},
		{"f", []string{"f"}, ""},
		{"lit[1]", []string{"lit[1]"}, ""},
		{"bazel-testlogs/**", []string{"bazel-testlogs/a/b"}, ""},
		{"bazel-testlogs/**", []string{"bazel-testlogs/a", "Makefile"}, "outside the requested path"},
		{"dir", []string{"dir-2/a"}, "outside the requested path"},
		{"dir/*.xml", []string{"dir/a.sh"}, "outside the requested path"},
		{"dir", []string{"dir/../Makefile"}, "invalid file"},
		{"dir", slices.Repeat([]string{"dir/a"}, execapi.MaxListFiles+1), "more than the limit"},
	} {
		h.rt.set(func() {
			h.rt.files = map[string]fakeFile{}
			for _, name := range tc.list {
				h.rt.files[name] = textFile("x", 0o644)
			}
			h.rt.listed = tc.list
		})
		status := http.StatusOK
		if tc.want != "" {
			status = http.StatusBadGateway
		}
		query := "?path=" + url.QueryEscape(tc.name)
		h.wantStatus("/v1/sessions/s/files/list"+query, status, tc.want)
		h.wantStatus("/v1/sessions/s/files"+query+"&format=tar.zst", status, tc.want)
	}
	h.wantCalls()
}

func TestClientDisconnectDuringDownloadReleasesSession(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.fileChunkBytes = 4 })
	h.session("s", map[string]fakeFile{"f": textFile("0123456789", 0o644)})
	started := make(chan struct{})
	h.rt.set(func() {
		h.rt.onFetch = func(ctx context.Context, f fetch) error {
			if f.start == 0 {
				return nil
			}
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.srv.URL+"/v1/sessions/s/files?path=f", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	<-started
	cancel()
	h.waitState("s", StateRunning)
	h.wantCalls()
}
