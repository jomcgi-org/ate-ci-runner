package agent

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const repoURLEnvVar = "REPO_URL"

// warmRepoURL returns the repository that a warm request syncs from, or "" to use the origin
// remote that the workspace already has.
func (s *Server) warmRepoURL(reqEnv map[string]string) string {
	for _, v := range []string{reqEnv[repoURLEnvVar], s.cfg.WarmEnv[repoURLEnvVar], os.Getenv(repoURLEnvVar)} {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

// syncWarmWorkspace checks the workspace out at rev, before the warm command runs. Files that
// git ignores stay, so the caches of the previous warm survive.
func (s *Server) syncWarmWorkspace(ctx context.Context, repoURL, rev string, env []string) error {
	start := time.Now()
	ws := workspaceSync{dir: s.cfg.WorkspaceDir, env: env}
	if err := os.MkdirAll(ws.dir, 0o755); err != nil {
		return fmt.Errorf("create workspace: %w", err)
	}
	if err := ws.ensureOrigin(ctx, repoURL); err != nil {
		return err
	}
	if err := s.fetchWarmRevision(ctx, ws, rev); err != nil {
		return err
	}
	// A forced checkout rewrites every file whose index entry looks stale, for example after a
	// restore that changed the inodes. Refresh the index first, so that unchanged files keep the
	// mtimes that build tools compare. It exits non-zero if a file has really changed.
	_, _ = ws.git(ctx, "update-index", "-q", "--refresh")
	// FETCH_HEAD, because a fetch by branch name does not move a local branch.
	if _, err := ws.git(ctx, "checkout", "--detach", "--force", "--quiet", "FETCH_HEAD"); err != nil {
		return err
	}
	// Without -x, ignored build outputs stay warm.
	if _, err := ws.git(ctx, "clean", "-fd", "--quiet"); err != nil {
		return err
	}
	s.logger.Info("warm git sync complete", slog.String("revision", rev), slog.Duration("duration", time.Since(start)))
	return nil
}

// ensureOrigin creates the repository if necessary and points origin at repoURL. An empty
// repoURL keeps the existing remote.
func (w workspaceSync) ensureOrigin(ctx context.Context, repoURL string) error {
	errNoURL := fmt.Errorf("no repository to sync from: set %s, or give the workspace an origin remote", repoURLEnvVar)
	if _, err := os.Lstat(filepath.Join(w.dir, ".git")); errors.Is(err, fs.ErrNotExist) {
		if repoURL == "" {
			return errNoURL
		}
		if _, err := w.git(ctx, "init", "-q"); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	current, err := w.git(ctx, "config", "--get", "remote.origin.url")
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case repoURL == "" && (err != nil || current == ""):
		return errNoURL
	case repoURL == "" || (err == nil && current == repoURL):
		return nil
	case err != nil:
		_, err = w.git(ctx, "remote", "add", "--", "origin", repoURL)
	default:
		_, err = w.git(ctx, "remote", "set-url", "--", "origin", repoURL)
	}
	return err
}

// fetchWarmRevision fetches rev and waits warmFetchBackoff between attempts, so a transient
// network error does not fail the refresh.
func (s *Server) fetchWarmRevision(ctx context.Context, ws workspaceSync, rev string) error {
	depth := "--depth=" + strconv.Itoa(s.cfg.WarmGitDepth)
	for attempt := 0; ; attempt++ {
		_, err := ws.git(ctx, "fetch", "--no-tags", "--quiet", depth, "origin", rev)
		if err == nil || ctx.Err() != nil || attempt >= len(s.warmFetchBackoff) {
			return err
		}
		wait := s.warmFetchBackoff[attempt]
		s.logger.Warn("warm git fetch failed; retrying",
			slog.Int("attempt", attempt+1),
			slog.Int("max_attempts", len(s.warmFetchBackoff)+1),
			slog.Duration("backoff", wait),
			slog.String("error", err.Error()),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}
