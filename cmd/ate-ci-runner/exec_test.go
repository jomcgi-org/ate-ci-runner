package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/agent"
	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func isolateGit(t *testing.T) {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	for _, who := range []string{"AUTHOR", "COMMITTER"} {
		t.Setenv("GIT_"+who+"_NAME", "Test")
		t.Setenv("GIT_"+who+"_EMAIL", "test@example.com")
	}
}

func gitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// localRepos returns a clone with an origin/main, and a second clone that acts as the workspace
// in the snapshot.
func localRepos(t *testing.T) (local, workspace string) {
	t.Helper()
	isolateGit(t)
	dir := t.TempDir()
	origin := filepath.Join(dir, "origin")
	gitCmd(t, dir, "init", "-q", "-b", "main", origin)
	for name, content := range map[string]string{
		"keep.txt": "keep", "edit.txt": "old", "gone.txt": "x", "staged-gone.txt": "x",
		"moved.txt": "a file that moves", "becomes-dir": "file", "dir/a.txt": "a", ".gitignore": "*.log\n",
	} {
		write(t, origin, name, content)
	}
	gitCmd(t, origin, "add", "-A")
	gitCmd(t, origin, "commit", "-q", "-m", "one")
	local, workspace = filepath.Join(dir, "local"), filepath.Join(dir, "ws")
	gitCmd(t, dir, "clone", "-q", origin, local)
	gitCmd(t, dir, "clone", "-q", origin, workspace)
	return local, workspace
}

// agentRuntime sends the exec calls of a real controller to one real agent.
type agentRuntime struct {
	*substrate.Client
	mu      sync.Mutex
	created int
	actors  map[string]substrate.ActorInfo
}

func (a *agentRuntime) ActiveSeed(context.Context) (substrate.SeedRef, error) {
	return substrate.SeedRef{TemplateName: "tpl", SourceTag: "tag-1"}, nil
}

func (a *agentRuntime) CreateSessionActor(_ context.Context, name string, seed substrate.SeedRef) (substrate.SessionActorInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.created++
	a.actors[name] = substrate.ActorInfo{Name: name}
	return substrate.SessionActorInfo{Name: name, SourceTag: seed.SourceTag}, nil
}

func (a *agentRuntime) DeleteRunner(_ context.Context, name, _ string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.actors, name)
	return nil
}

// startRemote runs the API and one agent for all sessions. The files of fileRoots can be read through a symlink.
func startRemote(t *testing.T, workspace string, fileRoots ...string) (*agentRuntime, string) {
	t.Helper()
	cfg := agent.DefaultConfig()
	cfg.WorkspaceDir, cfg.AllowedFileRoots = workspace, fileRoots
	cfg.DefaultWorkDir = filepath.Join("/tmp", "ate-exec-test-work")
	cfg.CombinedCABundle = filepath.Join(t.TempDir(), "ca.crt")
	t.Cleanup(func() { _ = os.RemoveAll(cfg.DefaultWorkDir) })
	router := httptest.NewServer(agent.New(cfg, slog.New(slog.DiscardHandler)).Handler())
	t.Cleanup(router.Close)
	client, err := substrate.NewClient(nil, router.URL, nil, substrate.ClientConfig{
		Atespace: "a", TemplatePref: "t-", ActorPrefix: "r-", AllowInsecureRouter: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	secrets := t.TempDir()
	write(t, secrets, "token", "tok")
	rc := remote.DefaultConfig()
	rc.ActorPrefix, rc.SecretDir = "r-", secrets
	rt := &agentRuntime{Client: client, actors: map[string]substrate.ActorInfo{}}
	c, err := remote.New(rc, rt, controller.NewMetrics("ns", "pool"), nil)
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)
	return rt, api.URL
}

func TestExecEndToEnd(t *testing.T) {
	local, workspace := localRepos(t)
	rt, server := startRemote(t, workspace)

	gitCmd(t, local, "checkout", "-q", "-b", "feat/My")
	write(t, local, "committed.txt", "committed")
	gitCmd(t, local, "add", "-A")
	gitCmd(t, local, "commit", "-q", "-m", "two")
	write(t, local, "edit.txt", "new")
	write(t, local, "new dir/ü.txt", "untracked")
	write(t, local, "ignored.log", "ignored")
	gitCmd(t, local, "mv", "moved.txt", "renamed.txt")
	gitCmd(t, local, "rm", "-q", "staged-gone.txt")
	for _, name := range []string{"gone.txt", "becomes-dir"} {
		if err := os.Remove(filepath.Join(local, name)); err != nil {
			t.Fatal(err)
		}
	}
	write(t, local, "becomes-dir/inner.txt", "inner")
	if err := os.WriteFile(filepath.Join(local, "run.sh"), []byte("#!/bin/sh\necho \"$GREETING from $(basename \"$PWD\")\"; echo problem >&2; exit 7\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("keep.txt", filepath.Join(local, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(local, "outside")); err != nil {
		t.Fatal(err)
	}
	write(t, workspace, "leftover.txt", "from an earlier exec")
	write(t, workspace, "warm.log", "warm ignored output")
	before := gitCmd(t, local, "status", "--porcelain")

	t.Chdir(filepath.Join(local, "dir"))
	t.Setenv("ATE_REMOTE_SERVER", server+"/")
	t.Setenv("ATE_REMOTE_TOKEN", "tok")
	var stdout, stderr bytes.Buffer
	code := runExec([]string{"--env=GREETING=hello", "--exec-dir=dir", "--", "../run.sh"}, &stdout, &stderr)
	if code != 7 || stdout.String() != "hello from dir\n" {
		t.Fatalf("code=%d stdout=%q stderr=%s", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{"ate-ci-runner: session feat-my-", "forking warm runner from tag tag-1", "\nproblem\n", "skipping outside", "exit code 7"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not contain %q:\n%s", want, stderr.String())
		}
	}
	if after := gitCmd(t, local, "status", "--porcelain"); after != before {
		t.Errorf("exec changed the local repository:\n%s", after)
	}
	if got, want := gitCmd(t, workspace, "rev-parse", "HEAD"), gitCmd(t, local, "rev-parse", "HEAD"); got != want {
		t.Errorf("remote HEAD = %s, want %s", got, want)
	}
	var files []string
	err := filepath.WalkDir(workspace, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(workspace, path)
		if d.IsDir() && rel == ".git" {
			return filepath.SkipDir
		}
		if !d.IsDir() {
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{".gitignore", "becomes-dir/inner.txt", "committed.txt", "dir/a.txt", "edit.txt", "keep.txt", "link", "new dir/ü.txt", "renamed.txt", "run.sh", "warm.log"}
	if !slices.Equal(files, want) {
		t.Errorf("remote files = %q, want %q", files, want)
	}
	if got, _ := os.ReadFile(filepath.Join(workspace, "edit.txt")); string(got) != "new" {
		t.Errorf("edit.txt = %q", got)
	}

	// The next command reuses the session; --quiet leaves only its output, and --no-sync
	// keeps the workspace.
	write(t, workspace, "leftover.txt", "x")
	stdout.Reset()
	stderr.Reset()
	if code := runExec([]string{"--quiet", "--no-sync", "cat", "leftover.txt"}, &stdout, &stderr); code != 0 || stdout.String() != "x" || stderr.Len() != 0 {
		t.Errorf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if rt.created != 1 {
		t.Errorf("created %d actors, want 1", rt.created)
	}
	if code := runExec([]string{"--refresh", "--quiet", "true"}, &stdout, &stderr); code != 0 || rt.created != 2 {
		t.Errorf("--refresh: code=%d created=%d", code, rt.created)
	}

	stderr.Reset()
	if code := runExec([]string{"--quiet", "--", "no-such-command"}, &stdout, &stderr); code != execapi.ExitNotFound || strings.Count(stderr.String(), "not found") != 1 {
		t.Errorf("missing command: code=%d stderr=%q", code, stderr.String())
	}
	stderr.Reset()
	if code := runExec([]string{"--token=wrong", "--", "true"}, &stdout, &stderr); code != execapi.ExitInfra || !strings.Contains(stderr.String(), "401") {
		t.Errorf("wrong token: code=%d stderr=%q", code, stderr.String())
	}
	stderr.Reset()
	if code := runExec([]string{"--base=origin/none", "--", "true"}, &stdout, &stderr); code != execapi.ExitInfra || !strings.Contains(stderr.String(), "--base") {
		t.Errorf("unknown base: code=%d stderr=%q", code, stderr.String())
	}
}

func TestExecStopsRemoteCommand(t *testing.T) {
	_, workspace := localRepos(t)
	_, server := startRemote(t, workspace)
	t.Chdir(t.TempDir()) // --no-sync needs no repository
	t.Setenv("ATE_REMOTE_TOKEN", "tok")
	pidFile := filepath.Join(workspace, "pid")
	start := func(args ...string) (int, string) {
		var stdout, stderr bytes.Buffer
		_ = os.Remove(pidFile)
		args = append(append([]string{"--server=" + server, "--no-sync", "--session=s1"}, args...), "--", "sh", "-c", "echo $$ > pid.tmp && mv pid.tmp pid; sleep 60")
		return runExec(args, &stdout, &stderr), stderr.String()
	}
	stopped := func() {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			raw, err := os.ReadFile(pidFile)
			if err != nil {
				t.Fatalf("the command did not start: %v", err)
			}
			if exec.Command("kill", "-0", strings.TrimSpace(string(raw))).Run() != nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the remote command still runs")
			}
		}
	}

	go func() {
		for {
			if _, err := os.Stat(pidFile); err == nil {
				_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	if code, stderr := start(); code != 128+int(syscall.SIGTERM) {
		t.Errorf("signal: code=%d stderr=%s", code, stderr)
	}
	stopped()
	// The session can still be busy with the cancelled command, so this also covers the retry.
	if code, stderr := start("--timeout=3s"); code != exitTimeout || !strings.Contains(stderr, "timed out") {
		t.Errorf("timeout: code=%d stderr=%s", code, stderr)
	}
	stopped()
}

func TestExecRetriesAndBrokenStreams(t *testing.T) {
	t.Chdir(t.TempDir())
	var calls atomic.Int32
	var respond func(w http.ResponseWriter, call int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("sent a token that is not configured")
		}
		respond(w, calls.Add(1))
	}))
	defer srv.Close()
	for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD"} {
		t.Setenv(name, "")
	}
	frame := func(w http.ResponseWriter, f execapi.Frame) { _ = json.NewEncoder(w).Encode(f) }
	zero := 0
	for _, tc := range []struct {
		name    string
		respond func(w http.ResponseWriter, call int32)
		code    int
		stderr  string
	}{
		{"capacity", func(w http.ResponseWriter, call int32) {
			if call == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"ok":false,"error":"all busy"}`))
				return
			}
			frame(w, execapi.Frame{Type: "a-future-type"})
			frame(w, execapi.Frame{Type: execapi.FrameExit, Code: &zero})
		}, 0, "waiting for a free runner: all busy"},
		{"no exit frame", func(w http.ResponseWriter, _ int32) {
			frame(w, execapi.Frame{Type: execapi.FramePing})
		}, execapi.ExitInfra, "ended before the command did"},
		{"proxy error", func(w http.ResponseWriter, _ int32) {
			http.Error(w, "bad gateway", http.StatusBadGateway)
		}, execapi.ExitInfra, `502: "bad gateway"`},
		{"redirect", func(w http.ResponseWriter, _ int32) {
			w.Header().Set("Location", "http://127.0.0.1:1/")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}, execapi.ExitInfra, "307"},
	} {
		calls.Store(0)
		respond = tc.respond
		var stdout, stderr bytes.Buffer
		if code := runExec([]string{"--server", srv.URL, "--no-sync", "true"}, &stdout, &stderr); code != tc.code || !strings.Contains(stderr.String(), tc.stderr) {
			t.Errorf("%s: code=%d stderr=%s", tc.name, code, stderr.String())
		}
	}
}

func TestExecUsageErrors(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ATE_REMOTE_SERVER", "")
	t.Setenv("ATE_REMOTE_TOKEN", "secret-token")
	files := t.TempDir()
	empty := filepath.Join(files, "empty")
	write(t, files, "empty", "\n")
	write(t, files, "two", "secret-token\nsecret-token\n")
	write(t, files, "control", "secret-token\x00x")
	write(t, files, "large", strings.Repeat("secret-token", maxTokenFile/12+1))
	const server = "--server=http://127.0.0.1:1"
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--", "true"}, "ATE_REMOTE_SERVER"},
		{[]string{"--server=127.0.0.1:8080", "--", "true"}, "http or https"},
		{[]string{server}, "command is required"},
		{[]string{server, "--session=a/b", "true"}, "--session"},
		{[]string{server, "--exec-dir=../x", "true"}, "exec_dir"},
		{[]string{server, "--env=X", "true"}, "KEY=VALUE"},
		{[]string{server, "--timeout=0s", "true"}, "--timeout"},
		{[]string{server, "--token=a", "--token-file=b", "true"}, "only one"},
		{[]string{server, "--token-file=" + empty, "true"}, "is empty"},
		{[]string{server, "--token-file=" + filepath.Join(files, "none"), "true"}, "no such file"},
		{[]string{server, "--token-file=" + files, "true"}, "is a directory"},
		{[]string{server, "--token-file=" + filepath.Join(files, "two"), "true"}, "must hold one token"},
		{[]string{server, "--token-file=" + filepath.Join(files, "control"), "true"}, "must hold one token"},
		{[]string{server, "--token-file=" + filepath.Join(files, "large"), "true"}, "is larger than"},
		{[]string{server, "--token=a", "--token-cmd=b", "true"}, "only one"},
		{[]string{server, "--token-file=a", "--token-cmd=b", "true"}, "only one"},
		{[]string{server, "--auth-header=X Token", "true"}, "--auth-header"},
		{[]string{server, "--auth-header=host", "true"}, "--auth-header"},
		{[]string{server, "--header=X-Key", "true"}, "KEY=VALUE"},
		{[]string{server, "--header==x", "true"}, "KEY=VALUE"},
		{[]string{server, "--header=X Key=x", "true"}, "KEY=VALUE"},
		{[]string{server, "--header=X-Key\r\nX-Other=x", "true"}, "KEY=VALUE"},
		{[]string{server, "--header=X-Key=x\r\nX-Other: y", "true"}, "control characters"},
		{[]string{server, "--header=content-type=x", "true"}, "cannot set Content-Type"},
		{[]string{server, "--header=Content-Length=1", "true"}, "cannot set Content-Length"},
		{[]string{server, "--header=host=x", "true"}, "cannot set Host"},
		{[]string{server, "--header=Expect=x", "true"}, "cannot set Expect"},
		{[]string{server, "--header=User-Agent=x", "true"}, "cannot set User-Agent"},
		{[]string{server, "--header=authorization=Bearer x", "true"}, "cannot set Authorization"},
		{[]string{server, "--auth-header=X-Mesh-Authorization", "--header=x-mesh-authorization=x", "true"}, "cannot set X-Mesh-Authorization"},
		{[]string{server, "--output=", "true"}, "path is empty"},
		{[]string{server, "--output=a:", "true"}, "REMOTE:LOCAL"},
		{[]string{server, "--output=/etc/passwd:x", "true"}, "is absolute"},
		{[]string{server, "--output=a", "--output=../b", "true"}, "contains \"..\""},
		{[]string{server, "--output=[a", "true"}, "invalid pattern"},
		{[]string{server, "--unknown", "true"}, "not defined"},
	} {
		var stdout, stderr bytes.Buffer
		if code := runExec(tc.args, &stdout, &stderr); code != exitUsage || !strings.Contains(stderr.String(), tc.want) || stdout.Len() != 0 {
			t.Errorf("%v: code=%d stderr=%s", tc.args, code, stderr.String())
		}
		if strings.Contains(stderr.String(), "secret-token") {
			t.Errorf("%v: the output has a secret: %s", tc.args, stderr.String())
		}
	}
	var stdout, stderr bytes.Buffer
	if code := runExec([]string{"--help"}, &stdout, &stderr); code != 0 || strings.Contains(stderr.String(), "secret-token") {
		t.Errorf("--help: code=%d stderr=%s", code, stderr.String())
	}
	stderr.Reset()
	if code := runExec([]string{server, "true"}, &stdout, &stderr); code != execapi.ExitInfra || !strings.Contains(stderr.String(), "not in a git working tree") {
		t.Errorf("no repository: code=%d stderr=%s", code, stderr.String())
	}
}

func TestExecTokenAndHeaders(t *testing.T) {
	t.Chdir(t.TempDir())
	var got http.Header
	var statuses []int // of the next answers; then 200
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		if len(statuses) > 0 {
			w.WriteHeader(statuses[0])
			statuses = statuses[1:]
			_, _ = w.Write([]byte(`{"ok":false,"error":"user \"alice\" is not allowed"}`))
			return
		}
		zero := 0
		_ = json.NewEncoder(w).Encode(execapi.Frame{Type: execapi.FrameExit, Code: &zero})
	}))
	defer srv.Close()
	run := func(args ...string) (int, string) {
		var stdout, stderr bytes.Buffer
		code := runExec(append(append([]string{"--server=" + srv.URL, "--no-sync"}, args...), "--", "true"), &stdout, &stderr)
		if strings.Contains(stdout.String()+stderr.String(), "s3cret") {
			t.Errorf("%q: the output has a secret: %s", args, stderr.String())
		}
		return code, stderr.String()
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	write(t, filepath.Dir(tokenFile), "token", " s3cret-file\n")
	missing := tokenFile + "-missing"
	for _, tc := range []struct {
		name       string
		env        map[string]string
		args       []string
		header     string
		wantHeader string
	}{
		{"command", nil, []string{"--token-cmd=printf ' s3cret-%s\n' cmd"}, "Authorization", "Bearer s3cret-cmd"},
		{"command from the environment", map[string]string{"ATE_REMOTE_TOKEN_CMD": "echo s3cret"}, nil, "Authorization", "Bearer s3cret"},
		{"flag over the token variable", map[string]string{"ATE_REMOTE_TOKEN": "env"}, []string{"--token-cmd=echo s3cret"}, "Authorization", "Bearer s3cret"},
		{"flag over the command variable", map[string]string{"ATE_REMOTE_TOKEN_CMD": "exit 1"}, []string{"--token=s3cret"}, "Authorization", "Bearer s3cret"},
		{"token variable over the command variable", map[string]string{"ATE_REMOTE_TOKEN": "s3cret", "ATE_REMOTE_TOKEN_CMD": "exit 1"}, nil, "Authorization", "Bearer s3cret"},
		{"file", nil, []string{"--token-file=" + tokenFile}, "Authorization", "Bearer s3cret-file"},
		{"file from the environment", map[string]string{"ATE_REMOTE_TOKEN_FILE": tokenFile}, nil, "Authorization", "Bearer s3cret-file"},
		{"token variable over the file variable", map[string]string{"ATE_REMOTE_TOKEN": "s3cret", "ATE_REMOTE_TOKEN_FILE": missing}, nil, "Authorization", "Bearer s3cret"},
		{"file variable over the command variable", map[string]string{"ATE_REMOTE_TOKEN_FILE": tokenFile, "ATE_REMOTE_TOKEN_CMD": "exit 1"}, nil, "Authorization", "Bearer s3cret-file"},
		{"token flag over the file variable", map[string]string{"ATE_REMOTE_TOKEN_FILE": missing}, []string{"--token=s3cret"}, "Authorization", "Bearer s3cret"},
		{"file flag over the variables", map[string]string{"ATE_REMOTE_TOKEN": "env", "ATE_REMOTE_TOKEN_FILE": missing}, []string{"--token-file=" + tokenFile}, "Authorization", "Bearer s3cret-file"},
		{"command flag over the file variable", map[string]string{"ATE_REMOTE_TOKEN_FILE": missing}, []string{"--token-cmd=echo s3cret"}, "Authorization", "Bearer s3cret"},
		{"auth header", nil, []string{"--token=s3cret", "--auth-header=X-Mesh-Authorization"}, "X-Mesh-Authorization", "Bearer s3cret"},
		{"auth header variable", map[string]string{"ATE_REMOTE_AUTH_HEADER": "X-Mesh-Authorization"}, []string{"--token=s3cret"}, "X-Mesh-Authorization", "Bearer s3cret"},
		{"extra header", nil, []string{"--header=CF-Access-Client-Id=id", "--header=CF-Access-Client-Secret=s3cret=="}, "CF-Access-Client-Secret", "s3cret=="},
		{"free auth header", nil, []string{"--token=s3cret", "--auth-header=X-Token", "--header=Authorization=Basic s3cret"}, "Authorization", "Basic s3cret"},
	} {
		for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
			t.Setenv(name, tc.env[name])
		}
		if code, stderr := run(tc.args...); code != 0 || got.Get(tc.header) != tc.wantHeader {
			t.Errorf("%s: code=%d %s=%q stderr=%s", tc.name, code, tc.header, got.Get(tc.header), stderr)
		}
		if tc.header == "X-Mesh-Authorization" && got.Get("Authorization") != "" {
			t.Errorf("%s: the token is also in Authorization", tc.name)
		}
	}

	for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
		t.Setenv(name, "")
	}
	for cmd, want := range map[string]string{
		"echo s3cret; echo no login >&2; exit 3": "no login\nate-ci-runner: --token-cmd failed: exit status 3",
		"true":                                   "must print one token",
		"echo s3cret; echo s3cret":               "must print one token",
	} {
		got = nil
		if code, stderr := run("--token-cmd=" + cmd); code != execapi.ExitInfra || !strings.Contains(stderr, want) || got != nil {
			t.Errorf("%q: code=%d request=%v stderr=%s", cmd, code, got, stderr)
		}
	}
	start := time.Now()
	pidFile := filepath.Join(t.TempDir(), "sleep.pid")
	if code, stderr := run("--timeout=200ms", "--token-cmd=sleep 20 & echo $! > "+pidFile+"; wait"); code != exitTimeout || time.Since(start) > 10*time.Second {
		t.Errorf("slow command: code=%d after %s stderr=%s", code, time.Since(start), stderr)
	}
	if raw, err := os.ReadFile(pidFile); err == nil {
		if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 0 {
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				t.Errorf("descendant process %d survived --token-cmd cancellation (kill 0 = %v)", pid, err)
			}
		}
	}

	statuses = []int{http.StatusForbidden}
	if code, stderr := run("--token=s3cret"); code != execapi.ExitInfra || !strings.Contains(stderr, `access denied: server returned 403: user "alice" is not allowed`) || strings.Contains(stderr, "ATE_REMOTE_TOKEN") {
		t.Errorf("forbidden: code=%d stderr=%s", code, stderr)
	}
	// A new token that is refused at once is not a matter of its age.
	statuses = []int{http.StatusUnauthorized}
	if code, stderr := run("--token-cmd=echo s3cret"); code != execapi.ExitInfra || !strings.Contains(stderr, "401") || !strings.Contains(stderr, "--token-cmd") {
		t.Errorf("unauthorized: code=%d stderr=%s", code, stderr)
	}

	// A token that expires during a short capacity wait refreshes once without lowering tokenCmdMinAge.
	runs := filepath.Join(t.TempDir(), "runs")
	statuses = []int{http.StatusTooManyRequests, http.StatusUnauthorized}
	if code, stderr := run("--token-cmd=echo x >> " + runs + "; echo s3cret"); code != 0 {
		t.Errorf("expired during the wait: code=%d stderr=%s", code, stderr)
	}
	if raw, _ := os.ReadFile(runs); string(raw) != "x\nx\n" {
		t.Errorf("--token-cmd runs = %q, want 2", raw)
	}

	// A second 401 right after that refresh does not loop.
	_ = os.Remove(runs)
	statuses = []int{http.StatusTooManyRequests, http.StatusUnauthorized, http.StatusUnauthorized}
	if code, stderr := run("--token-cmd=echo x >> " + runs + "; echo s3cret"); code != execapi.ExitInfra || !strings.Contains(stderr, "401") {
		t.Errorf("repeated 401 after wait: code=%d stderr=%s", code, stderr)
	}
	if raw, _ := os.ReadFile(runs); string(raw) != "x\nx\n" {
		t.Errorf("--token-cmd runs after repeated 401 = %q, want 2", raw)
	}
}

func TestExecTokenFileRotation(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
		t.Setenv(name, "")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "token")
	t.Setenv("ATE_REMOTE_TOKEN_FILE", file)
	const (
		busy         = http.StatusTooManyRequests
		conflict     = http.StatusConflict
		unauthorized = http.StatusUnauthorized
	)
	// Before each answer, the file gets the token with the same index, if there is one.
	type answer struct {
		status int
		token  string
	}
	for _, tc := range []struct {
		name    string
		answers []answer // then 200
		code    int
		stderr  string
		want    []string // tokens that the server got
	}{
		{"during a capacity wait", []answer{{busy, "s3cret-2"}}, 0, "", []string{"s3cret-1", "s3cret-2"}},
		{"during a busy session", []answer{{conflict, "s3cret-2"}}, 0, "", []string{"s3cret-1", "s3cret-2"}},
		{"during the request", []answer{{unauthorized, "s3cret-2"}}, 0, "", []string{"s3cret-1", "s3cret-2"}},
		{"unchanged", []answer{{unauthorized, ""}}, execapi.ExitInfra, "401", []string{"s3cret-1"}},
		{"new token refused", []answer{{unauthorized, "s3cret-2"}, {unauthorized, ""}}, execapi.ExitInfra, "401", []string{"s3cret-1", "s3cret-2"}},
		{"one retry only", []answer{{unauthorized, "s3cret-2"}, {unauthorized, "s3cret-3"}}, execapi.ExitInfra, "401", []string{"s3cret-1", "s3cret-2"}},
		{"again after a wait", []answer{{unauthorized, "s3cret-2"}, {busy, ""}, {unauthorized, "s3cret-3"}}, 0, "", []string{"s3cret-1", "s3cret-2", "s3cret-2", "s3cret-3"}},
		{"invalid file on a refusal", []answer{{unauthorized, "s3cret 2"}}, execapi.ExitInfra, "401", []string{"s3cret-1"}},
		{"invalid file during a wait", []answer{{busy, "s3cret 2"}}, execapi.ExitInfra, "must hold one token", []string{"s3cret-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write(t, dir, "token", "s3cret-1\n")
			var got []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = append(got, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
				if len(got) > len(tc.answers) {
					zero := 0
					_ = json.NewEncoder(w).Encode(execapi.Frame{Type: execapi.FrameExit, Code: &zero})
					return
				}
				next := tc.answers[len(got)-1]
				if next.token != "" {
					if err := os.WriteFile(file, []byte(next.token), 0o600); err != nil {
						t.Error(err)
					}
				}
				w.WriteHeader(next.status)
			}))
			defer srv.Close()
			var stdout, stderr bytes.Buffer
			code := runExec([]string{"--server=" + srv.URL, "--no-sync", "--", "true"}, &stdout, &stderr)
			if code != tc.code || !strings.Contains(stderr.String(), tc.stderr) || !slices.Equal(got, tc.want) {
				t.Errorf("code=%d tokens=%q stderr=%s", code, got, stderr.String())
			}
			if strings.Contains(stderr.String(), "s3cret") {
				t.Errorf("the output has a secret: %s", stderr.String())
			}
		})
	}
}

// A shell passes <(command) as a pipe, which can be read only once.
func TestExecTokenFromPipe(t *testing.T) {
	t.Setenv("ATE_REMOTE_TOKEN", "")
	fifo := filepath.Join(t.TempDir(), "token")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	go func() { _ = os.WriteFile(fifo, []byte("tok\n"), 0) }()
	opts, err := parseExecOptions([]string{"--server=http://127.0.0.1:1", "--token-file=" + fifo, "true"}, &bytes.Buffer{})
	if err != nil || opts.token != "tok" || opts.tokenFile != "" {
		t.Errorf("token = %q, file = %q, err = %v", opts.token, opts.tokenFile, err)
	}
}

// Kubelet rotates projected ServiceAccount tokens by swapping the ..data symlink atomically.
func TestExecTokenFileProjectedSymlinkSwap(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
		t.Setenv(name, "")
	}
	dir := t.TempDir()
	write(t, dir, "..v1/token", "projected-1\n")
	write(t, dir, "..v2/token", "projected-2\n")
	if err := os.Symlink("..v1", filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	tokenPath := filepath.Join(dir, "token")
	if err := os.Symlink("..data/token", tokenPath); err != nil {
		t.Fatal(err)
	}
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if len(got) == 1 {
			tmpLink := filepath.Join(dir, "..data_tmp")
			if err := os.Symlink("..v2", tmpLink); err != nil {
				t.Error(err)
			} else if err := os.Rename(tmpLink, filepath.Join(dir, "..data")); err != nil {
				t.Error(err)
			}
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		zero := 0
		_ = json.NewEncoder(w).Encode(execapi.Frame{Type: execapi.FrameExit, Code: &zero})
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := runExec([]string{"--server=" + srv.URL, "--token-file=" + tokenPath, "--no-sync", "--", "true"}, &stdout, &stderr)
	if code != 0 || !slices.Equal(got, []string{"projected-1", "projected-2"}) {
		t.Errorf("code=%d tokens=%q stderr=%s", code, got, stderr.String())
	}
}

func TestExecRedactsReflectedTokenInError(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, name := range []string{"ATE_REMOTE_TOKEN", "ATE_REMOTE_TOKEN_FILE", "ATE_REMOTE_TOKEN_CMD", "ATE_REMOTE_AUTH_HEADER"} {
		t.Setenv(name, "")
	}
	const secret = "super-secret-bearer-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("proxy rejected header: Bearer " + secret))
	}))
	defer srv.Close()
	var stdout, stderr bytes.Buffer
	code := runExec([]string{"--server=" + srv.URL, "--token=" + secret, "--no-sync", "--", "true"}, &stdout, &stderr)
	if code != execapi.ExitInfra || strings.Contains(stderr.String(), secret) || !strings.Contains(stderr.String(), "[redacted]") {
		t.Errorf("code=%d stderr=%s", code, stderr.String())
	}
}

func TestErrorMessageRedactsBeforeItShortens(t *testing.T) {
	const secret = `super"secret\bearer-token`
	for name, tc := range map[string]struct{ body, want string }{
		"across the cut":             {strings.Repeat("x", maxProxyError-5) + secret + "tail", `x[reda"`},
		"changed by the quotes":      {"token " + secret, `"token [redacted]"`},
		"across the end of the body": {strings.Repeat(secret, maxErrorBody/len(secret)+1), "[redacted]"},
		"in JSON":                    {`{"error":"bad super\"secret\\bearer-token"}`, "bad [redacted]"},
	} {
		msg := errorMessage(&http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader(tc.body))}, secret)
		if !strings.Contains(msg, tc.want) || strings.Contains(msg, "super") {
			t.Errorf("%s: %s", name, msg)
		}
	}
	// A long secret can still be in the first bytes when the body ends in the middle of it.
	long := strings.Repeat("s3cret-", 1000)
	body := io.NopCloser(strings.NewReader(strings.Repeat(long, 20)))
	if msg := errorMessage(&http.Response{StatusCode: http.StatusBadGateway, Body: body}, long); strings.Contains(msg, "s3cret") {
		t.Errorf("long secret: %s", msg)
	}
}

// cancelWriter cancels a context after the first bytes.
type cancelWriter struct {
	cancel context.CancelFunc
	n      int64
}

func (w *cancelWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	if w.n > 1<<20 {
		w.cancel()
	}
	return len(p), nil
}

func TestArchiveStopsInsideLargeFile(t *testing.T) {
	const size = 1 << 30
	dir := t.TempDir()
	write(t, dir, "large", "")
	if err := os.Truncate(filepath.Join(dir, "large"), size); err != nil { // sparse
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := &cancelWriter{cancel: cancel}
	added, err := (worktree{root: dir}).addFile(ctx, tar.NewWriter(out), "large")
	if added || !errors.Is(err, context.Canceled) {
		t.Errorf("added = %v, err = %v", added, err)
	}
	if out.n > 8<<20 {
		t.Errorf("packed %d bytes after the cancellation", out.n)
	}
}

func TestExecInRepositoryWithoutCommit(t *testing.T) {
	isolateGit(t)
	dir := t.TempDir()
	gitCmd(t, dir, "init", "-q", "-b", "main")
	write(t, dir, "new.txt", "x")
	t.Chdir(dir)
	var stdout, stderr bytes.Buffer
	code := runExec([]string{"--server=http://127.0.0.1:1", "--", "true"}, &stdout, &stderr)
	if code != execapi.ExitInfra || !strings.Contains(stderr.String(), "no commit yet") || !strings.Contains(stderr.String(), "--no-sync") {
		t.Errorf("code=%d stderr=%s", code, stderr.String())
	}
}

func TestSessionSlug(t *testing.T) {
	local, workspace := localRepos(t)
	ctx := context.Background()
	slug := func(dir string) string {
		t.Helper()
		s := sessionSlug(ctx, dir, true)
		if !execapi.ValidSessionID(s) {
			t.Errorf("invalid session ID %q", s)
		}
		return s
	}
	first := slug(local)
	if first != slug(local) || !strings.HasPrefix(first, "main-") {
		t.Errorf("slug is not stable: %s", first)
	}
	seen := []string{first, slug(workspace)}
	gitCmd(t, local, "checkout", "-q", "-b", "feat/"+strings.Repeat("long_ü", 20))
	seen = append(seen, slug(local))
	gitCmd(t, local, "checkout", "-q", "--detach")
	seen = append(seen, slug(local), sessionSlug(ctx, "/", false))
	slices.Sort(seen)
	if len(slices.Compact(seen)) != 5 {
		t.Errorf("slugs collide: %v", seen)
	}
}
