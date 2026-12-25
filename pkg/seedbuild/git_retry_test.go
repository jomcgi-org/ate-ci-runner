package seedbuild

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newRetryTestBuilder(t *testing.T, gitURL string, backoff ...time.Duration) *Builder {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Phase = PhaseCheckout
	cfg.WorkDir = t.TempDir()
	cfg.GitURL = gitURL
	b, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.gitFetchBackoff) != 2 {
		t.Fatalf("expected 3 fetch attempts by default, got backoff %v", b.gitFetchBackoff)
	}
	b.gitFetchBackoff = backoff
	return b
}

// installFlakyGit puts a git wrapper on PATH whose first failures fetches fail with msg.
// It returns a function reporting the number of fetches so far.
func installFlakyGit(t *testing.T, failures int, msg string) func() int {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git not installed")
	}
	dir := t.TempDir()
	log := filepath.Join(dir, "fetches")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = fetch ]; then
  echo x >> %q
  if [ "$(wc -l < %q)" -le %d ]; then echo %q >&2; exit 128; fi
fi
exec %q "$@"
`, log, log, failures, msg, realGit)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func() int {
		raw, _ := os.ReadFile(log)
		return strings.Count(string(raw), "\n")
	}
}

func TestShallowCloneRetriesTransientFetch(t *testing.T) {
	const tlsErr = "fatal: unable to access: GnuTLS recv error (-110): The TLS connection was non-properly terminated."
	repo := initTestGitRepo(t)
	out, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	head := strings.TrimSpace(string(out))

	for _, tc := range []struct {
		name        string
		failures    int
		msg         string
		wantFetches int
		wantErr     bool
	}{
		{"two transient failures", 2, tlsErr, 3, false},
		{"refused SHA goes straight to the ref", 1, "error: Server does not allow request for unadvertised object", 2, false},
		{"persistent failure is bounded", 100, tlsErr, 6, true}, // 3 for the SHA, 3 for the ref
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newRetryTestBuilder(t, repo, time.Millisecond, time.Millisecond)
			fetches := installFlakyGit(t, tc.failures, tc.msg)
			got, err := b.shallowClone(t.Context(), t.TempDir(), head, "")
			if (err != nil) != tc.wantErr || (err == nil && got != head) {
				t.Fatalf("shallowClone = %q, %v", got, err)
			}
			if n := fetches(); n != tc.wantFetches {
				t.Fatalf("fetches = %d, want %d", n, tc.wantFetches)
			}
		})
	}
}

func TestRetryGitFetchStopsOnContextCancel(t *testing.T) {
	b := newRetryTestBuilder(t, "https://example.com/repo.git", time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	fetchErr := errors.New("tls error")
	calls := 0
	done := make(chan error, 1)
	go func() {
		done <- b.retryGitFetch(ctx, func() error {
			calls++
			time.AfterFunc(20*time.Millisecond, cancel) // cancel during the backoff
			return fetchErr
		})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, fetchErr) || calls != 1 {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry ignored context cancellation")
	}
}
