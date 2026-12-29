package agent

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@example.com",
		"-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main"}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	file := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func execServer(t *testing.T, workspace string) *Server {
	t.Helper()
	cfg := DefaultConfig()
	cfg.WorkspaceDir = workspace
	cfg.WarmCmd = "true"
	cfg.DefaultWorkDir = "/tmp/ate-ci-runner-exec-test"
	srv := New(cfg, nil)
	srv.exitFn = func(code int) { t.Errorf("agent exited with %d after an exec", code) }
	return srv
}

type tarEntry struct {
	name, content, link string
	typ                 byte
	mode                int64
}

func dirtyFile(t *testing.T, gz bool, entries ...tarEntry) string {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		if e.typ == 0 {
			e.typ = tar.TypeReg
		}
		if e.mode == 0 {
			e.mode = 0o644
		}
		if err := tw.WriteHeader(&tar.Header{Name: e.name, Typeflag: e.typ, Linkname: e.link, Mode: e.mode, Size: int64(len(e.content))}); err != nil {
			t.Fatal(err)
		}
		_, _ = tw.Write([]byte(e.content))
	}
	_ = tw.Close()
	data := buf.Bytes()
	if gz {
		var zbuf bytes.Buffer
		zw := gzip.NewWriter(&zbuf)
		_, _ = zw.Write(data)
		_ = zw.Close()
		data = zbuf.Bytes()
	}
	file := filepath.Join(t.TempDir(), "dirty.tar")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func postExec(t *testing.T, srv *Server, meta execapi.Meta, bundle, dirty string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := execapi.NewBody(meta, bundle, dirty)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	req := httptest.NewRequest(http.MethodPost, "/exec", body)
	req.Header.Set("Content-Type", body.ContentType)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

func startExec(t *testing.T, srv *Server, meta execapi.Meta, bundle, dirty string) string {
	t.Helper()
	rr := postExec(t, srv, meta, bundle, dirty)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("POST /exec = %d %s", rr.Code, rr.Body)
	}
	var res execapi.StartResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil || !res.OK || res.ExecID == "" {
		t.Fatalf("bad start response %s: %v", rr.Body, err)
	}
	return res.ExecID
}

func pollLogs(t *testing.T, srv *Server, id string, offset int, wait string) (int, execapi.LogsResponse) {
	t.Helper()
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/exec/%s/logs?offset=%d&wait=%s", id, offset, wait), nil))
	var res execapi.LogsResponse
	if rr.Code == http.StatusOK {
		if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
			t.Fatal(err)
		}
	}
	return rr.Code, res
}

// drain follows the log to the end and returns stdout, stderr, and the last response.
func drain(t *testing.T, srv *Server, id string) (string, string, execapi.LogsResponse) {
	t.Helper()
	var stdout, stderr strings.Builder
	offset := 0
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		code, res := pollLogs(t, srv, id, offset, "5")
		if code != http.StatusOK {
			t.Fatalf("logs = %d", code)
		}
		for _, c := range res.Chunks {
			if c.Stream == execapi.StreamOut {
				stdout.Write(c.Data)
			} else {
				stderr.Write(c.Data)
			}
		}
		offset = res.NextOffset
		if res.Done {
			return stdout.String(), stderr.String(), res
		}
	}
	t.Fatal("exec did not finish")
	return "", "", execapi.LogsResponse{}
}

func run(t *testing.T, srv *Server, meta execapi.Meta, bundle, dirty string) (string, string, execapi.LogsResponse) {
	t.Helper()
	return drain(t, srv, startExec(t, srv, meta, bundle, dirty))
}

func sh(script string) []string { return []string{"sh", "-c", script} }

func healthz(t *testing.T, srv *Server) map[string]any {
	t.Helper()
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestExecRunsRepeatedlyAndLocksOutWarmAndDispatch(t *testing.T) {
	ws := t.TempDir()
	write(t, ws, "sub/x", "")
	srv := execServer(t, ws)
	if h := healthz(t, srv); h["exec_used"] != false || h["exec_running"] != false {
		t.Fatalf("unexpected healthz before exec: %v", h)
	}

	stdout, stderr, res := run(t, srv, execapi.Meta{
		Command: sh(`echo "$FOO $RUNNER_WORKDIR"; pwd; echo oops >&2; exit 7`),
		Env:     map[string]string{"FOO": "bar"},
		WorkDir: "/tmp/ate-ci-runner-exec-test/custom",
		ExecDir: "sub",
	}, "", "")
	wantDir, _ := filepath.EvalSymlinks(filepath.Join(ws, "sub"))
	if stdout != "bar /tmp/ate-ci-runner-exec-test/custom\n"+wantDir+"\n" || stderr != "oops\n" || res.ExitCode != 7 || res.Error != "" {
		t.Fatalf("stdout=%q stderr=%q res=%+v", stdout, stderr, res)
	}

	// The finished log stays readable, and the same actor accepts the next exec.
	stdout, _, res = run(t, srv, execapi.Meta{Command: []string{"/bin/echo", "again"}}, "", "")
	if stdout != "again\n" || res.ExitCode != 0 {
		t.Fatalf("second exec: %q %+v", stdout, res)
	}
	if h := healthz(t, srv); h["exec_used"] != true || h["exec_running"] != false {
		t.Fatalf("unexpected healthz after exec: %v", h)
	}
	for path, body := range map[string]string{"/warm": `{}`, "/dispatch": `{"command":["/bin/true"]}`} {
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		if rr.Code != http.StatusConflict {
			t.Errorf("POST %s after an exec = %d, want 409", path, rr.Code)
		}
	}
}

func TestExecConflicts(t *testing.T) {
	for name, set := range map[string]func(*Server){
		"warming": func(s *Server) { s.warming = true },
		"runner":  func(s *Server) { s.runnerStarted = true },
	} {
		srv := execServer(t, t.TempDir())
		set(srv)
		if rr := postExec(t, srv, execapi.Meta{Command: sh("true")}, "", ""); rr.Code != http.StatusConflict {
			t.Errorf("%s: POST /exec = %d, want 409", name, rr.Code)
		}
		if healthz(t, srv)["exec_used"] != false {
			t.Errorf("%s: a rejected exec must not mark the actor", name)
		}
	}
	srv := execServer(t, t.TempDir())
	id := startExec(t, srv, execapi.Meta{Command: sh("sleep 30")}, "", "")
	if rr := postExec(t, srv, execapi.Meta{Command: sh("true")}, "", ""); rr.Code != http.StatusConflict {
		t.Errorf("concurrent POST /exec = %d, want 409", rr.Code)
	}
	cancelExec(t, srv, id)
}

func cancelExec(t *testing.T, srv *Server, id string) {
	t.Helper()
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/exec/"+id+"/cancel", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"done":true`) {
		t.Fatalf("cancel = %d %s", rr.Code, rr.Body)
	}
}

func TestExecRejectsBadRequests(t *testing.T) {
	yes := sh("true")
	for name, meta := range map[string]execapi.Meta{
		"no command":        {},
		"NUL in command":    {Command: []string{"echo", "a\x00b"}},
		"reserved env":      {Command: yes, Env: map[string]string{"SSL_CERT_FILE": "/x"}},
		"bad env key":       {Command: yes, Env: map[string]string{"A-B": "1"}},
		"work_dir":          {Command: yes, WorkDir: "/etc/x"},
		"exec_dir parent":   {Command: yes, ExecDir: "../x"},
		"exec_dir absolute": {Command: yes, ExecDir: "/etc"},
		"option as rev":     {Command: yes, BaseSHA: "--upload-pack=x"},
		"rev range":         {Command: yes, BaseSHA: "a..b"},
		"head, no bundle":   {Command: yes, HeadSHA: "abc"},
		"delete parent":     {Command: yes, DeletedFiles: []string{"a/../../b"}},
		"delete absolute":   {Command: yes, DeletedFiles: []string{"/etc/passwd"}},
		"delete NUL":        {Command: yes, DeletedFiles: []string{"a\x00"}},
		"delete git":        {Command: yes, DeletedFiles: []string{".git/config"}},
		"delete GIT":        {Command: yes, DeletedFiles: []string{"sub/.GIT/config"}},
		"delete root":       {Command: yes, DeletedFiles: []string{"./"}},
	} {
		srv := execServer(t, t.TempDir())
		if rr := postExec(t, srv, meta, "", ""); rr.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s, want 400", name, rr.Code, rr.Body)
		}
		if healthz(t, srv)["exec_running"] != false {
			t.Errorf("%s: a rejected request keeps the actor busy", name)
		}
	}

	srv := execServer(t, t.TempDir())
	srv.cfg.MaxExecBodyBytes = 64
	if rr := postExec(t, srv, execapi.Meta{Command: yes}, "", ""); rr.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("large body = %d, want 413", rr.Code)
	}
}

func TestExecNotFoundCommandAndUnknownID(t *testing.T) {
	srv := execServer(t, t.TempDir())
	_, stderr, res := run(t, srv, execapi.Meta{Command: []string{"no-such-binary-here"}}, "", "")
	if res.ExitCode != execapi.ExitNotFound || res.Error == "" || !strings.Contains(stderr, "no-such-binary-here") {
		t.Fatalf("stderr=%q res=%+v", stderr, res)
	}
	if code, _ := pollLogs(t, srv, "nope", 0, "0"); code != http.StatusNotFound {
		t.Errorf("unknown exec_id = %d, want 404", code)
	}
}

func TestExecUsesPathOfRequest(t *testing.T) {
	ws, bin := t.TempDir(), t.TempDir()
	for dir, name := range map[string]string{bin: "mytool", ws: "local.sh"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\necho "+name+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	srv := execServer(t, ws)
	if out, _, _ := run(t, srv, execapi.Meta{Command: []string{"mytool"}, Env: map[string]string{"PATH": bin + ":/bin:/usr/bin"}}, "", ""); out != "mytool\n" {
		t.Errorf("PATH lookup: %q", out)
	}
	if out, _, _ := run(t, srv, execapi.Meta{Command: []string{"./local.sh"}}, "", ""); out != "local.sh\n" {
		t.Errorf("relative command: %q", out)
	}
}

func TestExecCancelKillsProcessGroup(t *testing.T) {
	ws := t.TempDir()
	srv := execServer(t, ws)
	id := startExec(t, srv, execapi.Meta{Command: sh(`sleep 300 & echo $!; wait`)}, "", "")
	_, res := pollLogs(t, srv, id, 0, "10")
	if len(res.Chunks) == 0 {
		t.Fatal("no output before cancel")
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(res.Chunks[0].Data)))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	cancelExec(t, srv, id)
	if took := time.Since(start); took > 4*time.Second {
		t.Errorf("cancel took %s", took)
	}
	_, _, last := drain(t, srv, id)
	if last.ExitCode != 128+int(syscall.SIGKILL) || last.Error != "cancelled" {
		t.Errorf("unexpected result %+v", last)
	}
	// The grandchild is dead, or a zombie if no init process reaps it here.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil || strings.Contains(string(stat), ") Z ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("grandchild %d survived the cancel: %s", pid, stat)
		}
	}
	// The next exec does not find the cancelled one still running.
	if out, _, _ := run(t, srv, execapi.Meta{Command: sh("echo ok")}, "", ""); out != "ok\n" {
		t.Errorf("exec after cancel: %q", out)
	}
}

func TestExecDoesNotWaitForDaemonOutput(t *testing.T) {
	srv := execServer(t, t.TempDir())
	start := time.Now()
	out, _, res := run(t, srv, execapi.Meta{Command: sh(`setsid sleep 20 & echo done`)}, "", "")
	if out != "done\n" || res.ExitCode != 0 || res.Error != "" || time.Since(start) > 10*time.Second {
		t.Fatalf("out=%q res=%+v after %s", out, res, time.Since(start))
	}
}

// repos returns an origin repository with two commits and a clone at the first one.
func repos(t *testing.T) (origin, ws, first, second string) {
	t.Helper()
	origin, ws = t.TempDir(), filepath.Join(t.TempDir(), "ws")
	git(t, origin, "init", "-q")
	write(t, origin, "a.txt", "one")
	write(t, origin, "gone.txt", "x")
	write(t, origin, ".gitignore", "out/\n")
	git(t, origin, "add", "-A")
	git(t, origin, "commit", "-qm", "first")
	first = git(t, origin, "rev-parse", "HEAD")
	git(t, origin, "clone", "-q", origin, ws)
	write(t, origin, "a.txt", "two")
	git(t, origin, "commit", "-qam", "second")
	return origin, ws, first, git(t, origin, "rev-parse", "HEAD")
}

func TestExecSyncsBundleDirtyAndDeletes(t *testing.T) {
	origin, ws, first, second := repos(t)
	// A developer clone with a local commit on top of the first one.
	dev := filepath.Join(t.TempDir(), "dev")
	git(t, origin, "clone", "-q", origin, dev)
	git(t, dev, "checkout", "-q", "-b", "feature", first)
	write(t, dev, "b.txt", "feature")
	git(t, dev, "add", "-A")
	git(t, dev, "commit", "-qm", "feature")
	head := git(t, dev, "rev-parse", "HEAD")
	bundle := filepath.Join(t.TempDir(), "b.bundle")
	git(t, dev, "bundle", "create", "-q", bundle, first+"..HEAD")

	// State of an earlier exec: a change, an untracked file, an ignored output, a stale lock.
	write(t, ws, "a.txt", "old dirty")
	write(t, ws, "left/over.txt", "old")
	write(t, ws, "out/cache", "warm")
	write(t, ws, ".git/index.lock", "")

	srv := execServer(t, ws)
	dirty := dirtyFile(t, true,
		tarEntry{name: "new/tool.sh", content: "#!/bin/sh\necho tool\n", mode: 0o755},
		tarEntry{name: "a.txt", content: "dirty"},
		tarEntry{name: "link", typ: tar.TypeSymlink, link: "new/tool.sh"},
	)
	script := `git rev-parse HEAD; cat a.txt b.txt out/cache; echo; ./link; ls gone.txt left 2>/dev/null; true`
	out, stderr, res := run(t, srv, execapi.Meta{
		Command: sh(script), BaseSHA: first, HeadSHA: head, DeletedFiles: []string{"gone.txt", "never/there"},
	}, bundle, dirty)
	if want := head + "\ndirtyfeaturewarm\ntool\n"; out != want || res.ExitCode != 0 {
		t.Fatalf("out=%q want=%q stderr=%q res=%+v", out, want, stderr, res)
	}

	// Without a bundle the workspace goes back to a clean base commit.
	out, stderr, _ = run(t, srv, execapi.Meta{Command: sh(`cat a.txt gone.txt out/cache; ls`), BaseSHA: first}, "", "")
	if out != "onexwarma.txt\ngone.txt\nout\n" {
		t.Fatalf("out=%q stderr=%q", out, stderr)
	}

	// clean_untracked=false keeps untracked files, and a missing base comes from origin.
	write(t, ws, "keep.txt", "keep")
	no := false
	out, stderr, res = run(t, srv, execapi.Meta{Command: sh(`cat a.txt keep.txt`), BaseSHA: second, CleanUntracked: &no}, "", "")
	if out != "twokeep" {
		t.Fatalf("out=%q stderr=%q res=%+v", out, stderr, res)
	}
	// The complete clone must not become a shallow one.
	if got := git(t, ws, "rev-parse", "--is-shallow-repository"); got != "false" {
		t.Errorf("is-shallow-repository = %s", got)
	}
}

func TestExecFetchesBaseIntoShallowWorkspaceAndAppliesBundle(t *testing.T) {
	origin, _, _, _ := repos(t)
	git(t, origin, "config", "uploadpack.allowAnySHA1InWant", "true")
	ws := filepath.Join(t.TempDir(), "ws")
	git(t, origin, "clone", "-q", "--depth=1", "file://"+origin, ws)
	write(t, origin, "a.txt", "three")
	git(t, origin, "commit", "-qam", "third")
	base := git(t, origin, "rev-parse", "HEAD")
	dev := filepath.Join(t.TempDir(), "dev")
	git(t, origin, "clone", "-q", origin, dev)
	write(t, dev, "b.txt", "local")
	git(t, dev, "add", "-A")
	git(t, dev, "commit", "-qm", "local")
	bundle := filepath.Join(t.TempDir(), "b.bundle")
	git(t, dev, "bundle", "create", "-q", bundle, base+"..HEAD")

	out, stderr, res := run(t, execServer(t, ws), execapi.Meta{Command: sh("cat a.txt b.txt"), BaseSHA: base}, bundle, "")
	if out != "threelocal" || res.ExitCode != 0 {
		t.Fatalf("out=%q stderr=%q res=%+v", out, stderr, res)
	}
}

func TestExecSyncFailureIsReported(t *testing.T) {
	_, ws, _, _ := repos(t)
	git(t, ws, "remote", "remove", "origin")
	missing := strings.Repeat("ab", 20)
	srv := execServer(t, ws)
	out, stderr, res := run(t, srv, execapi.Meta{Command: sh("echo ran"), BaseSHA: missing}, "", "")
	if out != "" || res.ExitCode != execapi.ExitInfra || !strings.Contains(res.Error, "no origin remote") || !strings.Contains(stderr, missing) {
		t.Fatalf("out=%q stderr=%q res=%+v", out, stderr, res)
	}
	_, _, res = run(t, execServer(t, t.TempDir()), execapi.Meta{Command: sh("true"), BaseSHA: missing}, "", "")
	if res.ExitCode != execapi.ExitInfra || !strings.Contains(res.Error, "not a git repository") {
		t.Fatalf("res=%+v", res)
	}
}

func TestExecDirMustStayInWorkspace(t *testing.T) {
	ws := t.TempDir()
	if err := os.Symlink("/etc", filepath.Join(ws, "etc")); err != nil {
		t.Fatal(err)
	}
	_, _, res := run(t, execServer(t, ws), execapi.Meta{Command: sh("pwd"), ExecDir: "etc"}, "", "")
	if res.ExitCode != execapi.ExitInfra || !strings.Contains(res.Error, "outside the workspace") {
		t.Fatalf("res=%+v", res)
	}
}

func TestExtractDirtyRejectsUnsafeEntries(t *testing.T) {
	for name, entry := range map[string]tarEntry{
		"parent":            {name: "../evil"},
		"nested parent":     {name: "a/../../evil"},
		"absolute":          {name: "/tmp/evil"},
		"git dir":           {name: ".git/hooks/pre-commit"},
		"nested git dir":    {name: "sub/.Git/config"},
		"absolute symlink":  {name: "l", typ: tar.TypeSymlink, link: "/etc/passwd"},
		"escaping symlink":  {name: "d/l", typ: tar.TypeSymlink, link: "../../x"},
		"symlink into git":  {name: "l", typ: tar.TypeSymlink, link: ".git/config"},
		"hard link":         {name: "l", typ: tar.TypeLink, link: "a"},
		"fifo":              {name: "f", typ: tar.TypeFifo},
		"character device":  {name: "f", typ: tar.TypeChar},
		"through a symlink": {name: "outside/evil"},
		"through git link":  {name: "gitlink/evil"},
	} {
		t.Run(name, func(t *testing.T) {
			ws, outside := t.TempDir(), t.TempDir()
			write(t, ws, ".git/config", "")
			_ = os.Symlink(outside, filepath.Join(ws, "outside"))
			_ = os.Symlink(".git", filepath.Join(ws, "gitlink"))
			root, err := os.OpenRoot(ws)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			if err := extractDirty(context.Background(), root, dirtyFile(t, false, entry), 1<<20); err == nil {
				t.Error("entry was accepted")
			}
			if left, _ := os.ReadDir(outside); len(left) != 0 {
				t.Errorf("wrote outside the workspace: %v", left)
			}
			if _, err := os.Lstat(filepath.Join(ws, ".git/evil")); err == nil {
				t.Error("wrote into .git")
			}
		})
	}
}

func TestExtractDirtyReplacesLinksAndLimitsSize(t *testing.T) {
	ws := t.TempDir()
	target := filepath.Join(t.TempDir(), "target")
	write(t, filepath.Dir(target), "target", "safe")
	if err := os.Symlink(target, filepath.Join(ws, "f")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(ws)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := extractDirty(context.Background(), root, dirtyFile(t, true, tarEntry{name: "f", content: "new", mode: 0o4755}), 1<<20); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(target); string(got) != "safe" {
		t.Errorf("wrote through a symlink: %q", got)
	}
	if info, _ := os.Lstat(filepath.Join(ws, "f")); info.Mode() != 0o755 {
		t.Errorf("mode = %v, want a regular file with 0755", info.Mode())
	}
	big := dirtyFile(t, true, tarEntry{name: "zeros", content: strings.Repeat("\x00", 1<<20)})
	if err := extractDirty(context.Background(), root, big, 1<<16); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Errorf("size limit: %v", err)
	}
	// removeFile must not follow a symlinked parent either.
	if err := os.Symlink(filepath.Dir(target), filepath.Join(ws, "d")); err != nil {
		t.Fatal(err)
	}
	if err := removeFile(root, "d/target"); err == nil {
		t.Error("deleted through a symlink")
	}
}

func TestExecLogOffsetsTruncationAndWakeup(t *testing.T) {
	ctx := context.Background()
	l := newExecLog(maxExecLogBytes)
	l.append("out", []byte("a"))
	l.append("out", []byte("b"))
	l.append("err", []byte("c"))
	res, err := l.poll(ctx, 0, 0)
	if err != nil || len(res.Chunks) != 2 || string(res.Chunks[0].Data) != "ab" || res.NextOffset != 2 || res.Done {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	// A chunk that was read does not grow, so a repeated poll returns the same data first.
	l.append("err", []byte("d"))
	res, _ = l.poll(ctx, 1, 0)
	if len(res.Chunks) != 2 || string(res.Chunks[0].Data) != "c" || string(res.Chunks[1].Data) != "d" {
		t.Fatalf("res=%+v", res)
	}
	if _, err := l.poll(ctx, 99, 0); err == nil {
		t.Error("offset past the end was accepted")
	}

	// A waiting poll returns at once on new output, and again when the exec finishes.
	for _, wake := range []func(){func() { l.append("out", []byte("e")) }, func() { l.finish(3, "", time.Second) }} {
		got := make(chan execapi.LogsResponse, 1)
		start := time.Now()
		next := l.first + len(l.chunks)
		go func() {
			r, _ := l.poll(ctx, next, time.Minute)
			got <- r
		}()
		time.Sleep(20 * time.Millisecond)
		wake()
		res = <-got
		if time.Since(start) > 10*time.Second {
			t.Fatal("poll did not wake up")
		}
	}
	if !res.Done || res.ExitCode != 3 || res.DurationMS != 1000 {
		t.Fatalf("res=%+v", res)
	}

	small := newExecLog(200)
	for range 50 {
		small.append("out", []byte("x"))
		small.append("err", []byte("y"))
	}
	res, _ = small.poll(ctx, 0, 0)
	if !strings.Contains(string(res.Chunks[0].Data), "dropped 97 output chunks") || res.NextOffset != 100 {
		t.Fatalf("res=%+v", res)
	}

	// One response is bounded, and Done waits for the last chunk.
	large := newExecLog(maxExecLogBytes)
	large.append("out", make([]byte, 3*maxLogPollBytes))
	large.finish(0, "", 0)
	res, _ = large.poll(ctx, 0, 0)
	if res.Done || len(res.Chunks) != maxLogPollBytes/maxLogChunkBytes {
		t.Fatalf("done=%v chunks=%d", res.Done, len(res.Chunks))
	}
}
