package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// fileServer returns an agent that also reads the files of roots.
func fileServer(t *testing.T, workspace string, roots ...string) *Server {
	t.Helper()
	cfg := DefaultConfig()
	cfg.WorkspaceDir, cfg.AllowedFileRoots = workspace, roots
	cfg.WarmCmd = "true"
	cfg.DefaultWorkDir = "/tmp/ate-ci-runner-exec-test"
	return New(cfg, nil)
}

func getFiles(srv *Server, endpoint, name string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, endpoint+"?"+url.Values{"path": {name}}.Encode(), nil)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func listed(t *testing.T, srv *Server, name string) []string {
	t.Helper()
	rec := getFiles(srv, "/files/list", name)
	if rec.Code != http.StatusOK {
		t.Fatalf("list %q = %d %s", name, rec.Code, rec.Body)
	}
	var res execapi.FileListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || !res.OK || res.Files == nil {
		t.Fatalf("list %q = %s (%v)", name, rec.Body, err)
	}
	paths := []string{}
	for _, f := range res.Files {
		paths = append(paths, f.Path)
	}
	return paths
}

func symlink(t *testing.T, target, name string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, name); err != nil {
		t.Fatal(err)
	}
}

func randomBytes(n int) []byte {
	data := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{1}).Read(data)
	return data
}

func hexSum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestFileRanges(t *testing.T) {
	ws := t.TempDir()
	srv := execServer(t, ws)
	data := randomBytes(100_000)
	write(t, ws, "out/app", string(data))
	if err := os.Chmod(filepath.Join(ws, "out/app"), 0o755); err != nil {
		t.Fatal(err)
	}

	whole := getFiles(srv, "/files", "out/app")
	h := whole.Header()
	if whole.Code != http.StatusOK || !bytes.Equal(whole.Body.Bytes(), data) {
		t.Fatalf("status %d, %d bytes", whole.Code, whole.Body.Len())
	}
	for name, want := range map[string]string{
		execapi.HeaderFileSize: "100000", execapi.HeaderFileSHA256: hexSum(data), execapi.HeaderFileMode: "0755",
		"ETag": `"` + hexSum(data) + `"`, "Accept-Ranges": "bytes", "Cache-Control": "no-store", "Content-Length": "100000",
	} {
		if h.Get(name) != want {
			t.Errorf("%s = %q, want %q", name, h.Get(name), want)
		}
	}

	var got []byte
	for start := 0; start < len(data); start += 30_000 {
		rec := getFiles(srv, "/files", "out/app", "Range", fmt.Sprintf("bytes=%d-%d", start, start+29_999), "If-Match", h.Get("ETag"))
		wantRange := fmt.Sprintf("bytes %d-%d/100000", start, min(start+29_999, 99_999))
		if rec.Code != http.StatusPartialContent || rec.Header().Get("Content-Range") != wantRange || rec.Header().Get(execapi.HeaderFileSize) != "100000" {
			t.Fatalf("chunk at %d = %d %v", start, rec.Code, rec.Header())
		}
		got = append(got, rec.Body.Bytes()...)
	}
	if !bytes.Equal(got, data) {
		t.Error("the chunks are not the file")
	}
	if rec := getFiles(srv, "/files", "out/app", "Range", "bytes=99990-"); rec.Code != http.StatusPartialContent || !bytes.Equal(rec.Body.Bytes(), data[99_990:]) {
		t.Errorf("open range = %d, %d bytes", rec.Code, rec.Body.Len())
	}
	for _, bad := range []string{"bytes=100000-", "bytes=5-4", "bytes=-5", "bytes=0-1,3-4", "items=0-1", "bytes=x-"} {
		if rec := getFiles(srv, "/files", "out/app", "Range", bad); rec.Code != http.StatusRequestedRangeNotSatisfiable || rec.Header().Get("Content-Range") != "bytes */100000" {
			t.Errorf("%s = %d %v", bad, rec.Code, rec.Header())
		}
	}
}

func TestFileEmptyAndZstd(t *testing.T) {
	ws := t.TempDir()
	srv := execServer(t, ws)
	write(t, ws, "empty", "")
	rec := getFiles(srv, "/files", "empty", "Range", "bytes=0-99", "Accept-Encoding", "zstd")
	if rec.Code != http.StatusOK || rec.Header().Get(execapi.HeaderFileSize) != "0" || rec.Header().Get(execapi.HeaderFileSHA256) != hexSum(nil) || rec.Body.Len() != 0 {
		t.Errorf("empty file = %d %v", rec.Code, rec.Header())
	}

	text := strings.Repeat("compress me ", 10_000)
	write(t, ws, "text", text)
	rec = getFiles(srv, "/files", "text", "Range", "bytes=12-60011", "Accept-Encoding", "gzip, zstd")
	if rec.Code != http.StatusPartialContent || rec.Header().Get("Content-Encoding") != "zstd" || rec.Body.Len() > 10_000 {
		t.Fatalf("zstd = %d %v, %d bytes", rec.Code, rec.Header(), rec.Body.Len())
	}
	if rec.Header().Get(execapi.HeaderFileSHA256) != hexSum([]byte(text)) {
		t.Error("the digest is not the one of the uncompressed file")
	}
	dec, err := execapi.NewZstdReader(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	if got, err := io.ReadAll(dec); err != nil || string(got) != text[12:60_012] {
		t.Errorf("got %d bytes, %v", len(got), err)
	}
}

func TestFileIfMatchSeesChanges(t *testing.T) {
	ws := t.TempDir()
	srv := execServer(t, ws)
	file := filepath.Join(ws, "f")
	old := time.Now().Add(-time.Hour)
	set := func(content string, mtime time.Time) {
		t.Helper()
		write(t, ws, "f", content)
		if err := os.Chtimes(file, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	set("one", old)
	etag := getFiles(srv, "/files", "f").Header().Get("ETag")
	if rec := getFiles(srv, "/files", "f", "If-Match", etag); rec.Code != http.StatusOK {
		t.Errorf("unchanged = %d", rec.Code)
	}
	set("two", old.Add(time.Minute))
	rec := getFiles(srv, "/files", "f", "If-Match", etag, "Range", "bytes=0-1")
	if rec.Code != http.StatusPreconditionFailed {
		t.Errorf("changed = %d", rec.Code)
	}
	// A write just after the digest can leave the time as it was.
	now := time.Now().Add(time.Minute)
	set("abc", now)
	etag = getFiles(srv, "/files", "f").Header().Get("ETag")
	set("xyz", now)
	if rec := getFiles(srv, "/files", "f", "If-Match", etag); rec.Code != http.StatusPreconditionFailed {
		t.Errorf("changed with the same time = %d", rec.Code)
	}
}

func TestFileContainment(t *testing.T) {
	base := t.TempDir()
	ws, out, other := filepath.Join(base, "ws"), filepath.Join(base, "bazel-out"), filepath.Join(base, "bazel-out-2")
	write(t, ws, "ok.txt", "ok")
	write(t, ws, ".git/config", "secret")
	write(t, ws, "sub/.git/config", "secret")
	write(t, out, "bin/app", "binary")
	write(t, out, ".git/config", "secret")
	write(t, other, "x", "secret")
	symlink(t, filepath.Join(out, "bin"), filepath.Join(ws, "bazel-bin"))
	symlink(t, out, filepath.Join(ws, "all"))
	symlink(t, other, filepath.Join(ws, "other"))
	symlink(t, "/etc/passwd", filepath.Join(ws, "passwd"))
	symlink(t, "/proc/self", filepath.Join(ws, "proc"))
	symlink(t, "/var/run", filepath.Join(ws, "run"))
	symlink(t, ".git", filepath.Join(ws, "meta"))
	symlink(t, "../bazel-out/bin/app", filepath.Join(ws, "relative"))
	symlink(t, "missing", filepath.Join(ws, "broken"))
	symlink(t, "loop", filepath.Join(ws, "loop"))
	if err := syscall.Mkfifo(filepath.Join(ws, "fifo"), 0o644); err != nil {
		t.Fatal(err)
	}
	symlink(t, "/dev/null", filepath.Join(ws, "null"))

	srv := execServer(t, ws)
	if rec := getFiles(srv, "/files", "bazel-bin/app"); rec.Code != http.StatusForbidden {
		t.Errorf("without an allowed root = %d", rec.Code)
	}
	srv = fileServer(t, ws, filepath.Join(base, "none"), out)
	for name, want := range map[string]int{
		"ok.txt":            http.StatusOK,
		"./ok.txt":          http.StatusOK,
		"bazel-bin/app":     http.StatusOK,
		"relative":          http.StatusOK,
		"other/x":           http.StatusForbidden, // only the prefix of the name is the same
		"passwd":            http.StatusForbidden,
		"proc/environ":      http.StatusForbidden,
		"run":               http.StatusForbidden,
		"meta/config":       http.StatusForbidden,
		"all/.git/config":   http.StatusBadRequest,
		".git/config":       http.StatusBadRequest,
		"sub/.GIT/config":   http.StatusBadRequest,
		"../bazel-out/x":    http.StatusBadRequest,
		"/etc/passwd":       http.StatusBadRequest,
		"":                  http.StatusBadRequest,
		"ok.txt\x00":        http.StatusBadRequest,
		"fifo":              http.StatusForbidden,
		"null":              http.StatusForbidden,
		"missing":           http.StatusNotFound,
		"broken":            http.StatusNotFound,
		"ok.txt/x":          http.StatusNotFound,
		"bazel-bin/missing": http.StatusNotFound,
		"bazel-bin":         http.StatusBadRequest,
	} {
		rec := getFiles(srv, "/files", name)
		if rec.Code != want || strings.Contains(rec.Body.String(), "secret") {
			t.Errorf("%q = %d %s, want %d", name, rec.Code, rec.Body, want)
		}
		if isDir := rec.Header().Get(execapi.HeaderFileType) == execapi.FileTypeDirectory; isDir != (name == "bazel-bin") {
			t.Errorf("%q: directory = %v", name, isDir)
		}
	}
	if rec := getFiles(srv, "/files", "loop"); rec.Code == http.StatusOK {
		t.Error("a symlink loop was read")
	}
	for name, want := range map[string]int{"passwd": 403, "proc": 403, "meta": 403, "fifo": 403, "missing": 404, "missing/*": 404, "proc/*": 403, "*.none": 404} {
		if rec := getFiles(srv, "/files/list", name); rec.Code != want {
			t.Errorf("list %q = %d %s, want %d", name, rec.Code, rec.Body, want)
		}
	}
	want := []string{"all/bin/app", "bazel-bin/app", "ok.txt", "relative"}
	if got := listed(t, srv, "**"); !slices.Equal(got, want) {
		t.Errorf("list ** = %q, want %q", got, want)
	}
}

func TestFileRootsArePinned(t *testing.T) {
	base := t.TempDir()
	ws, late, real, secret := filepath.Join(base, "ws"), filepath.Join(base, "late"), filepath.Join(base, "real"), filepath.Join(base, "secret")
	write(t, ws, "f", "workspace")
	write(t, real, "f", "aliased")
	write(t, secret, "f", "secret")
	symlink(t, real, filepath.Join(base, "alias"))
	symlink(t, ws, filepath.Join(base, "ws-alias"))
	symlink(t, filepath.Join(base, "alias"), filepath.Join(ws, "by-name"))
	symlink(t, "../real/f", filepath.Join(ws, "by-path"))
	symlink(t, "by-path", filepath.Join(ws, "chain"))
	symlink(t, "../secret/../ws/f", filepath.Join(ws, "detour"))
	symlink(t, late, filepath.Join(ws, "out"))
	srv := fileServer(t, filepath.Join(base, "ws-alias"), filepath.Join(base, "alias"), late)
	want := func(name string, status int, content string) {
		t.Helper()
		rec := getFiles(srv, "/files", name)
		if rec.Code != status || (status == http.StatusOK && rec.Body.String() != content) || strings.Contains(rec.Body.String(), "secret") {
			t.Errorf("%s = %d %s, want %d", name, rec.Code, rec.Body, status)
		}
	}
	want("f", http.StatusOK, "workspace")
	want("by-name/f", http.StatusOK, "aliased")
	want("by-path", http.StatusOK, "aliased")
	want("chain", http.StatusOK, "aliased")
	want("detour", http.StatusOK, "workspace")

	// A build can create a root, but not choose where it leads.
	want("out/f", http.StatusForbidden, "")
	symlink(t, secret, late)
	want("out/f", http.StatusForbidden, "")
	if rec := getFiles(srv, "/files/list", "out*/**"); rec.Code != http.StatusNotFound {
		t.Errorf("list behind a replaced root = %d %s", rec.Code, rec.Body)
	}
	if err := os.Remove(late); err != nil {
		t.Fatal(err)
	}
	write(t, late, "f", "built")
	want("out/f", http.StatusOK, "built")

	if err := os.Rename(ws, ws+"-old"); err != nil {
		t.Fatal(err)
	}
	symlink(t, secret, ws)
	want("f", http.StatusForbidden, "")
	if rec := getFiles(srv, "/files/list", "**"); rec.Code != http.StatusForbidden {
		t.Errorf("list of a replaced workspace = %d %s", rec.Code, rec.Body)
	}
}

// A process in the sandbox can replace a directory between the check of a path and its use.
func TestFileReadDoesNotFollowReplacedDirectory(t *testing.T) {
	for name, link := range map[string]string{"outside": "../secret", "git metadata": ".git"} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			ws := filepath.Join(base, "ws")
			write(t, ws, "dir/config", "ok")
			write(t, ws, ".git/config", "secret")
			write(t, base, "secret/config", "secret")
			srv := fileServer(t, ws)
			roots, err := srv.openFileRoots()
			if err != nil {
				t.Fatal(err)
			}
			defer roots.close()
			file, err := roots.resolveRel("dir/config")
			if err != nil {
				t.Fatal(err)
			}
			dir, err := roots.resolveRel("dir")
			if err != nil {
				t.Fatal(err)
			}
			if f, _, err := file.open(); err != nil {
				t.Fatal(err)
			} else {
				f.Close()
			}
			if err := os.RemoveAll(filepath.Join(ws, "dir")); err != nil {
				t.Fatal(err)
			}
			symlink(t, link, filepath.Join(ws, "dir"))
			if f, _, err := file.open(); err == nil {
				f.Close()
				t.Error("the file behind the symlink was opened")
			}
			if d, err := dir.openDir(); err == nil {
				d.Close()
				t.Error("the directory behind the symlink was opened")
			}
		})
	}
}

// blockedWriter stands still at the first write of a body.
type blockedWriter struct {
	*httptest.ResponseRecorder
	started, finish chan struct{}
}

func (w *blockedWriter) Write(p []byte) (int, error) {
	if w.started != nil {
		close(w.started)
		w.started = nil
		<-w.finish
	}
	return w.ResponseRecorder.Write(p)
}

func TestNoProcessStartsDuringFileRead(t *testing.T) {
	ws := t.TempDir()
	write(t, ws, "f", "content")
	for _, endpoint := range []string{"/files", "/files/list"} {
		srv := execServer(t, ws)
		started := make(chan struct{})
		w := &blockedWriter{httptest.NewRecorder(), started, make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			srv.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, endpoint+"?path=f", nil))
		}()
		<-started
		if rec := postExec(t, srv, execapi.Meta{Command: sh("true")}, "", ""); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "being read") {
			t.Errorf("exec during %s = %d %s", endpoint, rec.Code, rec.Body)
		}
		for path, body := range map[string]string{"/warm": "", "/dispatch": `{"command":["/bin/sh","-c","true"]}`} {
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
			if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "being read") {
				t.Errorf("%s during %s = %d %s", path, endpoint, rec.Code, rec.Body)
			}
		}
		if rec := getFiles(srv, "/files", "f"); rec.Code != http.StatusOK {
			t.Errorf("a second read = %d %s", rec.Code, rec.Body)
		}
		close(w.finish)
		<-done
		if w.Code != http.StatusOK {
			t.Errorf("%s = %d", endpoint, w.Code)
		}
		run(t, srv, execapi.Meta{Command: sh("true")}, "", "")
		// A refused request must not block the actor either.
		getFiles(srv, endpoint, "/etc/passwd")
		getFiles(srv, endpoint, "missing")
		run(t, srv, execapi.Meta{Command: sh("true")}, "", "")
	}
}

func TestFileReadsNeedAnIdleAgent(t *testing.T) {
	ws := t.TempDir()
	write(t, ws, "f", "x")
	for name, set := range map[string]func(*Server){
		"runner":  func(s *Server) { s.runnerStarted = true },
		"warm":    func(s *Server) { s.warming = true },
		"command": func(s *Server) { s.execRunning = true },
	} {
		srv := execServer(t, ws)
		set(srv)
		for _, endpoint := range []string{"/files", "/files/list"} {
			if rec := getFiles(srv, endpoint, "f"); rec.Code != http.StatusConflict {
				t.Errorf("%s during a %s = %d", endpoint, name, rec.Code)
			}
		}
	}

	srv := execServer(t, ws)
	id := startExec(t, srv, execapi.Meta{Command: sh("sleep 60")}, "", "")
	if rec := getFiles(srv, "/files", "f"); rec.Code != http.StatusConflict {
		t.Errorf("during an exec = %d", rec.Code)
	}
	cancelExec(t, srv, id)
	drain(t, srv, id)
	run(t, srv, execapi.Meta{Command: sh("printf new > f")}, "", "")
	if rec := getFiles(srv, "/files", "f"); rec.Code != http.StatusOK || rec.Body.String() != "new" {
		t.Errorf("after an exec = %d %q", rec.Code, rec.Body)
	}
}

func TestListFiles(t *testing.T) {
	base := t.TempDir()
	ws, out := filepath.Join(base, "ws"), filepath.Join(base, "out")
	for _, name := range []string{"a.txt", "b.xml", "dir/c.xml", "dir/deep/er/d.xml", "dir/deep/e.txt", "dir/.git/x.xml", ".hidden/f.xml", "lit[1].txt", "dir/z1", "dir/z2", "dir/z33"} {
		write(t, ws, name, "12345")
	}
	write(t, out, "test/r.xml", "")
	symlink(t, out, filepath.Join(ws, "bazel-out"))
	symlink(t, "..", filepath.Join(ws, "dir/deep/up"))              // to dir
	symlink(t, ws, filepath.Join(out, "test/workspace"))            // back into the workspace
	symlink(t, filepath.Join(out, "test"), filepath.Join(out, "t")) // no cycle
	if err := os.MkdirAll(filepath.Join(ws, "nothing"), 0o755); err != nil {
		t.Fatal(err)
	}
	srv := fileServer(t, ws, out)
	for name, want := range map[string][]string{
		"a.txt":           {"a.txt"},
		"dir":             {"dir/c.xml", "dir/deep/e.txt", "dir/deep/er/d.xml", "dir/z1", "dir/z2", "dir/z33"},
		"dir/":            {"dir/c.xml", "dir/deep/e.txt", "dir/deep/er/d.xml", "dir/z1", "dir/z2", "dir/z33"},
		"nothing":         {},
		"*.xml":           {"b.xml"},
		"dir/z?":          {"dir/z1", "dir/z2"},
		"dir/z[13]*":      {"dir/z1", "dir/z33"},
		"*/*.xml":         {".hidden/f.xml", "dir/c.xml"},
		"dir/**/*.xml":    {"dir/c.xml", "dir/deep/er/d.xml"},
		"dir/**/er/**":    {"dir/deep/er/d.xml"},
		"dir/deep/**":     {"dir/deep/e.txt", "dir/deep/er/d.xml"},
		"bazel-out/**":    {"bazel-out/t/r.xml", "bazel-out/test/r.xml"},
		"bazel-*/*/*.xml": {"bazel-out/t/r.xml", "bazel-out/test/r.xml"},
		"lit[1].txt":      {"lit[1].txt"}, // the file with this name wins over the pattern
	} {
		got := listed(t, srv, name)
		// The way back into the workspace is a legal path, but must end.
		got = slices.DeleteFunc(got, func(p string) bool { return strings.Contains(p, "/workspace/") })
		if !slices.Equal(got, want) {
			t.Errorf("%q = %q, want %q", name, got, want)
		}
	}
	var res execapi.FileListResponse
	if err := json.Unmarshal(getFiles(srv, "/files/list", "a.txt").Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if want := (execapi.FileEntry{Path: "a.txt", Size: 5, Mode: "0644"}); len(res.Files) != 1 || res.Files[0] != want {
		t.Errorf("entry = %+v", res.Files)
	}

	srv.maxListedFiles = 6
	if got := listed(t, srv, "dir"); len(got) != 6 {
		t.Errorf("at the limit: %d files", len(got))
	}
	srv.maxListedFiles = 5
	if rec := getFiles(srv, "/files/list", "dir"); rec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec.Body.String(), "more than 5 files") {
		t.Errorf("above the limit = %d %s", rec.Code, rec.Body)
	}
	for _, bad := range []string{"[a", "../*", "/etc/*", ".git/*", ""} {
		if rec := getFiles(srv, "/files/list", bad); rec.Code != http.StatusBadRequest {
			t.Errorf("%q = %d", bad, rec.Code)
		}
	}
}

func TestAllowedFileRootsConfig(t *testing.T) {
	roots, err := ParseFileRoots(`["/bazel-out","/data/x"]`)
	if err != nil || !slices.Equal(roots, []string{"/bazel-out", "/data/x"}) {
		t.Errorf("got %q, %v", roots, err)
	}
	if roots, err := ParseFileRoots(" "); err != nil || roots != nil {
		t.Errorf("empty value: %q, %v", roots, err)
	}
	for _, raw := range []string{`["/"]`, `["//"]`, `["a"]`, `["/a/"]`, `["/a/../b"]`, `["/a\u0000"]`, `[""]`, `"/a"`, `/a`, `[1]`} {
		if _, err := ParseFileRoots(raw); err == nil {
			t.Errorf("%s was accepted", raw)
		}
	}
	srv := execServer(t, t.TempDir())
	t.Setenv(AllowFileRootsEnvVar, `["/bazel-out"]`)
	env, err := srv.buildEnv(nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, AllowFileRootsEnvVar) }) {
		t.Error("the setting reaches the jobs")
	}
}
