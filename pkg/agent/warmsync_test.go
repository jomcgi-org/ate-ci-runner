package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type warmState struct {
	Status     string `json:"status"`
	Error      string `json:"error"`
	StderrTail string `json:"stderr_tail"`
}

// warmOrigin is a bare repository and a clone that pushes to it.
type warmOrigin struct {
	t         *testing.T
	url, work string
}

func newWarmOrigin(t *testing.T) *warmOrigin {
	t.Helper()
	o := &warmOrigin{t: t, url: filepath.Join(t.TempDir(), "origin.git"), work: t.TempDir()}
	git(t, o.work, "init", "-q", "--bare", o.url)
	// GitHub and GitLab also serve commits by SHA.
	git(t, o.url, "config", "uploadpack.allowAnySHA1InWant", "true")
	git(t, o.work, "init", "-q")
	return o
}

func (o *warmOrigin) commit(files map[string]string) string {
	o.t.Helper()
	for name, content := range files {
		write(o.t, o.work, name, content)
	}
	git(o.t, o.work, "add", "-A")
	git(o.t, o.work, "commit", "-q", "-m", "c")
	git(o.t, o.work, "push", "-q", o.url, "HEAD:refs/heads/main")
	return git(o.t, o.work, "rev-parse", "HEAD")
}

func warmSyncServer(t *testing.T, workspace, warmCmd string) *Server {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_SYSTEM", "/dev/null")
	t.Setenv(repoURLEnvVar, "")
	srv := execServer(t, workspace)
	srv.cfg.WarmCmd = warmCmd
	srv.cfg.WarmGitSync = true
	srv.warmFetchBackoff = []time.Duration{time.Millisecond, time.Millisecond}
	return srv
}

func warm(t *testing.T, srv *Server, rev string, env map[string]string) warmState {
	t.Helper()
	post(t, srv, "/warm", map[string]any{"revision": rev, "env": env})
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/warm/status", nil))
		var st warmState
		if err := json.Unmarshal(rr.Body.Bytes(), &st); err != nil {
			t.Fatal(err)
		}
		if st.Status != "running" {
			return st
		}
	}
	t.Fatal("warm did not finish")
	return warmState{}
}

func warmOK(t *testing.T, srv *Server, rev string, env map[string]string) {
	t.Helper()
	if st := warm(t, srv, rev, env); st.Status != "succeeded" {
		t.Fatalf("warm %s: %+v", rev, st)
	}
}

func readFile(t *testing.T, elem ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(elem...))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestWarmGitSync(t *testing.T) {
	origin := newWarmOrigin(t)
	script := "echo \"$TARGET_REVISION\" >> target/warmed\n"
	rev1 := origin.commit(map[string]string{
		".gitignore": "target/\n", "a.txt": "one", "same.txt": "same", "old.txt": "old", "scripts/warm.sh": "mkdir target\n" + script,
	})
	ws := filepath.Join(t.TempDir(), "missing", "ws")
	// The script comes from the revision, and the command finds it by its relative path.
	srv := warmSyncServer(t, ws, "sh ./scripts/warm.sh")
	env := map[string]string{repoURLEnvVar: origin.url}

	warmOK(t, srv, rev1, env)
	if got := git(t, ws, "rev-parse", "HEAD"); got != rev1 {
		t.Fatalf("HEAD = %s, want %s", got, rev1)
	}
	if got := git(t, ws, "remote", "get-url", "origin"); got != origin.url {
		t.Fatalf("origin = %s", got)
	}

	// Leave the workspace dirty, and give an unchanged file a stale index entry.
	write(t, ws, "a.txt", "changed by the build")
	write(t, ws, "junk/untracked.txt", "x")
	past := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(filepath.Join(ws, "same.txt"), past, past); err != nil {
		t.Fatal(err)
	}
	git(t, origin.work, "rm", "-q", "old.txt")
	rev2 := origin.commit(map[string]string{"b.txt": "two", "scripts/warm.sh": script})

	// Without REPO_URL, the existing origin remote is enough.
	warmOK(t, srv, rev2, nil)
	if got := git(t, ws, "rev-parse", "HEAD"); got != rev2 {
		t.Fatalf("HEAD = %s, want %s", got, rev2)
	}
	if a, b := readFile(t, ws, "a.txt"), readFile(t, ws, "b.txt"); a != "one" || b != "two" {
		t.Fatalf("a.txt=%q b.txt=%q", a, b)
	}
	for _, gone := range []string{"junk", "old.txt"} {
		if _, err := os.Stat(filepath.Join(ws, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there: %v", gone, err)
		}
	}
	if got := readFile(t, ws, "target/warmed"); got != rev1+"\n"+rev2+"\n" {
		t.Fatalf("ignored cache was not kept: %q", got)
	}
	if info, err := os.Stat(filepath.Join(ws, "same.txt")); err != nil || !info.ModTime().Equal(past) {
		t.Fatalf("the sync rewrote an unchanged file: %v %v", info.ModTime(), err)
	}

	// The same revision again also restores tracked files.
	write(t, ws, "a.txt", "changed again")
	warmOK(t, srv, rev2, env)
	if got := readFile(t, ws, "a.txt"); got != "one" {
		t.Fatalf("a.txt = %q after a warm at the same revision", got)
	}

	// A branch name resolves on the remote, not to a stale local branch.
	git(t, ws, "branch", "main", rev1)
	warmOK(t, srv, "main", env)
	if got := git(t, ws, "rev-parse", "HEAD"); got != rev2 {
		t.Fatalf("HEAD = %s after a warm at main, want %s", got, rev2)
	}
}

func TestWarmGitSyncDepth(t *testing.T) {
	origin := newWarmOrigin(t)
	var rev string
	for i := range 4 {
		rev = origin.commit(map[string]string{"n": fmt.Sprint(i)})
	}
	ws := t.TempDir()
	srv := warmSyncServer(t, ws, "true")
	srv.cfg.WarmGitDepth = 2
	warmOK(t, srv, rev, map[string]string{repoURLEnvVar: origin.url})
	if got := git(t, ws, "rev-list", "--count", "HEAD"); got != "2" {
		t.Fatalf("history has %s commits, want 2", got)
	}
}

func TestWarmGitSyncRepoURLPrecedence(t *testing.T) {
	origins := map[string]*warmOrigin{}
	revs := map[string]string{}
	for _, name := range []string{"request", "warm-env", "container", "remote"} {
		origins[name] = newWarmOrigin(t)
		revs[name] = origins[name].commit(map[string]string{"name": name})
	}
	ws := t.TempDir()
	git(t, ws, "init", "-q")
	srv := warmSyncServer(t, ws, "true")
	expect := func(name string, env map[string]string) {
		t.Helper()
		warmOK(t, srv, revs[name], env)
		if got := git(t, ws, "remote", "get-url", "origin"); got != origins[name].url || readFile(t, ws, "name") != name {
			t.Fatalf("synced from %s, want %s", got, name)
		}
	}

	git(t, ws, "remote", "add", "origin", origins["remote"].url)
	expect("remote", nil)
	t.Setenv(repoURLEnvVar, origins["container"].url)
	expect("container", nil)
	srv.cfg.WarmEnv = map[string]string{repoURLEnvVar: origins["warm-env"].url}
	expect("warm-env", nil)
	expect("request", map[string]string{repoURLEnvVar: origins["request"].url})

	// A repository without an origin remote gets one.
	git(t, ws, "remote", "remove", "origin")
	expect("warm-env", nil)
}

func TestWarmGitSyncWithoutRepo(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ran")
	ws := t.TempDir()
	srv := warmSyncServer(t, ws, "touch "+marker)
	for range 2 {
		st := warm(t, srv, "abcdef123456", nil)
		if st.Status != "failed" || st.Error != "git sync failed" || !strings.Contains(st.StderrTail, "set REPO_URL") {
			t.Fatalf("unexpected status: %+v", st)
		}
		git(t, ws, "init", "-q") // The second round has a repository, but no origin.
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the warm command ran after a failed sync")
	}

	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/warm", nil))
	if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "revision is required") {
		t.Fatalf("warm without a revision = %d %s", rr.Code, rr.Body)
	}
}

// installFetchWrapper puts a git on PATH that runs onFetch for each fetch, and otherwise the real
// git. It returns the number of fetches so far.
func installFetchWrapper(t *testing.T, onFetch string) func() int {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	log := filepath.Join(dir, "fetches")
	script := fmt.Sprintf("#!/bin/sh\ncase \" $* \" in *\" fetch \"*)\n  echo x >> %q\n  n=$(wc -l < %q)\n  %s;;\nesac\nexec %q \"$@\"\n",
		log, log, onFetch, realGit)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func() int {
		raw, _ := os.ReadFile(log)
		return strings.Count(string(raw), "\n")
	}
}

func TestWarmGitSyncRetriesFetch(t *testing.T) {
	if got := New(DefaultConfig(), nil).warmFetchBackoff; len(got) != 2 {
		t.Fatalf("want 3 fetch attempts by default, got backoff %v", got)
	}
	for _, tc := range []struct {
		failures, fetches int
		status            string
	}{{2, 3, "succeeded"}, {3, 3, "failed"}} {
		t.Run(tc.status, func(t *testing.T) {
			origin := newWarmOrigin(t)
			rev := origin.commit(map[string]string{"a": "1"})
			srv := warmSyncServer(t, t.TempDir(), "true")
			fetches := installFetchWrapper(t, fmt.Sprintf(`if [ "$n" -le %d ]; then echo "GnuTLS recv error" >&2; exit 128; fi`, tc.failures))
			st := warm(t, srv, rev, map[string]string{repoURLEnvVar: origin.url})
			if st.Status != tc.status || fetches() != tc.fetches {
				t.Fatalf("got %+v after %d fetches, want %s after %d", st, fetches(), tc.status, tc.fetches)
			}
			if tc.status == "failed" && !strings.Contains(st.StderrTail, "GnuTLS recv error") {
				t.Fatalf("the git error is missing: %+v", st)
			}
		})
	}
}

func TestWarmGitSyncStopsWhenCancelled(t *testing.T) {
	origin := newWarmOrigin(t)
	rev := origin.commit(map[string]string{"a": "1"})
	for name, onFetch := range map[string]string{"fetch": "sleep 60", "backoff": "exit 128"} {
		t.Run(name, func(t *testing.T) {
			srv := warmSyncServer(t, t.TempDir(), "true")
			srv.warmFetchBackoff = []time.Duration{time.Minute}
			fetches := installFetchWrapper(t, onFetch)
			env, err := srv.buildEnv(nil, "/tmp")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- srv.syncWarmWorkspace(ctx, origin.url, rev, env) }()
			for deadline := time.Now().Add(10 * time.Second); fetches() == 0 && time.Now().Before(deadline); {
				time.Sleep(5 * time.Millisecond)
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) || fetches() != 1 {
					t.Fatalf("got %v after %d fetches", err, fetches())
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the sync ignored the cancellation")
			}
		})
	}
}

// The fetch must trust the egress-mitm CA, and the agent settings must not reach the command.
func TestWarmGitSyncEnvironment(t *testing.T) {
	origin := newWarmOrigin(t)
	rev := origin.commit(map[string]string{"a": "1"})
	dumps := t.TempDir()
	srv := warmSyncServer(t, t.TempDir(), "env > "+filepath.Join(dumps, "cmd"))
	srv.cfg.EgressMITMCA = filepath.Join(dumps, "egress.crt")
	srv.cfg.CombinedCABundle = filepath.Join(dumps, "ca", "bundle.crt")
	write(t, dumps, "egress.crt", "egress-pem\n")
	t.Setenv(WarmGitSyncEnvVar, "true")
	t.Setenv(WarmGitDepthEnvVar, "50")
	installFetchWrapper(t, "env > "+filepath.Join(dumps, "fetch"))
	warmOK(t, srv, rev, map[string]string{repoURLEnvVar: origin.url})

	fetch, cmd := readFile(t, dumps, "fetch"), readFile(t, dumps, "cmd")
	for _, want := range []string{"GIT_SSL_CAINFO=" + srv.cfg.CombinedCABundle, "GIT_TERMINAL_PROMPT=0"} {
		if !strings.Contains(fetch, want) {
			t.Errorf("git fetch ran without %s", want)
		}
	}
	if !strings.Contains(cmd, "REPO_URL="+origin.url) || strings.Contains(cmd, "AGENT_WARM_GIT") {
		t.Errorf("unexpected warm command environment:\n%s", cmd)
	}
}

func TestWarmGitSyncConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WarmGitDepth = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("the depth must not matter without the sync: %v", err)
	}
	cfg.WarmGitSync = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected depth 0 to be rejected")
	}
	cfg.WarmGitDepth = 1
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.WorkspaceDir = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected a missing workspace to be rejected")
	}
}
