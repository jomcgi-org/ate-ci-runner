// Package agent implements the in-sandbox HTTP entrypoint for Agent Substrate golden-snapshot
// CI runner actors.
//
// Lifecycle:
//  1. Optional warmup phase before golden snapshot capture (e.g. warming a build tool JVM
//     or language toolchain cache offline).
//  2. HTTP server on :80 (or --listen) serving:
//     - GET  /healthz   200 JSON (Substrate wakeupProbe)
//     - POST /warm      Runs the operator-configured warm hook in a trusted maintenance actor
//     and returns 202 Accepted. Poll GET /warm/status before taking a snapshot.
//     Permanently returns 409 Conflict once /dispatch has started.
//     - POST /dispatch  Starts one provider-agnostic ephemeral runner command, returns 202 Accepted,
//     and exits the actor when the runner process finishes.
//     - POST /exec      Syncs the workspace and starts one command of a remote session, returns
//     202 Accepted, and keeps the actor alive for the next one. Poll GET /exec/{id}/logs for
//     output and the exit code; POST /exec/{id}/cancel kills it. The first /exec permanently
//     locks out /warm and /dispatch.
//     - GET  /files     Reads one file of the workspace, or a byte range of it. GET /files/list lists the
//     files below a directory or of a glob. Both return 409 while a command, runner, or warm hook runs, and
//     none of these can start before the read ends.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

const (
	maxBodyBytes    = 128 * 1024
	maxWarmErrBytes = 4096

	// WarmEnvVar and SanitizeEnvVar are the environment equivalents of --warm-env
	// (a JSON object of string values) and --sanitize-env, so an ActorTemplate can
	// configure the agent whatever its container command is.
	WarmEnvVar     = "AGENT_WARM_ENV"
	SanitizeEnvVar = "AGENT_SANITIZE_ENV"

	// WarmGitSyncEnvVar and WarmGitDepthEnvVar are the environment equivalents of
	// --warm-git-sync and --warm-git-depth.
	WarmGitSyncEnvVar  = "AGENT_WARM_GIT_SYNC"
	WarmGitDepthEnvVar = "AGENT_WARM_GIT_DEPTH"

	// AllowFileRootsEnvVar is the environment equivalent of --allow-file-root: a JSON array of
	// absolute paths.
	AllowFileRootsEnvVar = "AGENT_ALLOW_FILE_ROOTS"
)

var (
	safeRunnerNameRe = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._-]{0,63}$`)
	safeRevisionRe   = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._/-]{0,127}$`)
	validEnvKeyRe    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// reservedEnvKeys cannot be overridden by caller-supplied dispatch payloads.
var reservedEnvKeys = map[string]bool{
	"SSL_CERT_FILE":       true,
	"GIT_SSL_CAINFO":      true,
	"CURL_CA_BUNDLE":      true,
	"REQUESTS_CA_BUNDLE":  true,
	"NODE_EXTRA_CA_CERTS": true,
	"RUNNER_WORKDIR":      true,
	"LD_PRELOAD":          true,
	"LD_LIBRARY_PATH":     true,
}

// sanitizedEnvKeys are the only container variables inherited with Config.SanitizeEnv.
// buildEnv still applies the policy-controlled values on top.
var sanitizedEnvKeys = []string{
	"PATH",
	"LANG",
	"SSL_CERT_FILE",
	"GIT_SSL_CAINFO",
	"CURL_CA_BUNDLE",
	"REQUESTS_CA_BUNDLE",
	"NODE_EXTRA_CA_CERTS",
}

// sanitizedEnvDefaults fill baseline variables the container does not set.
var sanitizedEnvDefaults = map[string]string{
	"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
	"LANG": "C.UTF-8",
}

// Config configures the in-sandbox agent server.
type Config struct {
	ListenAddr       string
	WorkspaceDir     string
	WarmupCmd        string
	WarmCmd          string
	RunnerBinary     string
	RunnerDir        string
	SystemCABundle   string
	EgressMITMCA     string
	CombinedCABundle string
	MetaFile         string
	DefaultWorkDir   string
	// WarmEnv is applied identically to the warm command and the runner process, so
	// client-environment drift does not invalidate caches across the snapshot boundary.
	// Per-request variables override it.
	WarmEnv map[string]string
	// SanitizeEnv starts both processes from a minimal deterministic baseline instead
	// of inheriting the full container environment.
	SanitizeEnv bool
	// WarmGitSync checks WorkspaceDir out at the requested revision before each POST /warm
	// command, from REPO_URL or the existing origin remote.
	WarmGitSync bool
	// WarmGitDepth is the history depth of the WarmGitSync fetch.
	WarmGitDepth int
	// MaxExecBodyBytes limits a POST /exec request (default execapi.DefaultMaxBodyBytes).
	MaxExecBodyBytes int64
	// AllowedFileRoots are directories outside WorkspaceDir whose files GET /files may read through
	// a symlink in the workspace, such as the output directory of a build tool.
	AllowedFileRoots []string
}

// Validate rejects malformed or policy-controlled WarmEnv keys, unusable git sync settings, and unsafe
// file roots.
func (c Config) Validate() error {
	if err := validateExtraEnv(c.WarmEnv); err != nil {
		return fmt.Errorf("invalid warm env: %w", err)
	}
	if c.WarmGitSync {
		if c.WarmGitDepth < 1 {
			return fmt.Errorf("invalid warm git depth %d: want at least 1", c.WarmGitDepth)
		}
		if c.WorkspaceDir == "" {
			return errors.New("warm git sync requires a workspace directory")
		}
	}
	return validateFileRoots(c.AllowedFileRoots)
}

// ParseWarmEnv parses and validates a WarmEnvVar value; an empty value yields an empty map.
func ParseWarmEnv(raw string) (map[string]string, error) {
	env := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return env, nil
	}
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		return nil, fmt.Errorf("want a JSON object of string values: %w", err)
	}
	if env == nil { // JSON null
		env = map[string]string{}
	}
	return env, Config{WarmEnv: env}.Validate()
}

func validateFileRoots(roots []string) error {
	for _, root := range roots {
		switch {
		case strings.ContainsRune(root, 0):
			return errors.New("an allowed file root contains a NUL byte")
		case !filepath.IsAbs(root) || filepath.Clean(root) != root:
			return fmt.Errorf("allowed file root %q must be a clean absolute path", root)
		case root == "/":
			return errors.New(`allowed file root "/" would expose the whole file system`)
		}
	}
	return nil
}

// ParseFileRoots parses and validates an AllowFileRootsEnvVar value; an empty value yields no roots.
func ParseFileRoots(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var roots []string
	if err := json.Unmarshal([]byte(raw), &roots); err != nil {
		return nil, fmt.Errorf("want a JSON array of absolute paths: %w", err)
	}
	return roots, validateFileRoots(roots)
}

// DefaultConfig returns production defaults for an Agent Substrate sandbox container.
func DefaultConfig() Config {
	return Config{
		ListenAddr:       ":80",
		WorkspaceDir:     "/ws",
		RunnerBinary:     "/opt/actions-runner/bin/Runner.Listener",
		RunnerDir:        "/opt/actions-runner",
		SystemCABundle:   "/etc/ssl/certs/ca-certificates.crt",
		EgressMITMCA:     "/etc/substrate/ca/egress-mitm.crt",
		CombinedCABundle: "/tmp/.ate-ca/substrate-ca-bundle.crt",
		MetaFile:         "/etc/ate-ci-seed-meta.json",
		DefaultWorkDir:   "/tmp/runner-work",
		WarmGitDepth:     50,
		MaxExecBodyBytes: execapi.DefaultMaxBodyBytes,
	}
}

// Server serves /healthz, /warm, /dispatch, /exec, and /files inside a sandbox actor.
type Server struct {
	cfg    Config
	logger *slog.Logger
	exitFn func(int)

	maxListedFiles   int
	warmFetchBackoff []time.Duration // waits between git fetch attempts of a warm sync

	fileRoots []rootPath // the workspace and the allowed file roots, see newRootPaths

	mu            sync.Mutex
	warmupMS      float64
	meta          map[string]any
	warming       bool
	warmStatus    string // "idle", "running", "succeeded", "failed"
	warmRevision  string
	warmErr       string
	warmStderr    string
	runnerStarted bool
	runnerPID     int
	runnerName    string
	execUsed      bool // never reset: the actor ran untrusted session commands
	execRunning   bool
	exec          *execRun           // the running or last exec
	filesReading  int                // file requests in progress
	digests       map[fileKey]string // SHA-256 digests of files, at most maxDigests
}

// New constructs a Server with the given config.
func New(cfg Config, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Server{
		cfg:        cfg,
		meta:       readMeta(cfg.MetaFile),
		warmStatus: "idle",
		logger:     logger,
		exitFn:     os.Exit,

		maxListedFiles:   execapi.MaxListFiles,
		fileRoots:        newRootPaths(cfg),
		digests:          make(map[fileKey]string),
		warmFetchBackoff: []time.Duration{2 * time.Second, 4 * time.Second},
	}
}

func readMeta(path string) map[string]any {
	if path == "" {
		return map[string]any{}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return map[string]any{}
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil || out == nil {
		return map[string]any{}
	}
	return out
}

// RunWarmup executes Config.WarmupCmd (if configured) before golden snapshot capture.
func (s *Server) RunWarmup(ctx context.Context) error {
	if strings.TrimSpace(s.cfg.WarmupCmd) == "" {
		return nil
	}
	start := time.Now()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", s.cfg.WarmupCmd)
	if s.cfg.WorkspaceDir != "" {
		cmd.Dir = s.cfg.WorkspaceDir
	}
	if len(s.cfg.WarmEnv) > 0 || s.cfg.SanitizeEnv {
		// Processes started here (e.g. a build daemon) live on in the golden snapshot,
		// so they need the same environment as later warm and runner processes.
		workDir, err := validateAndCreateWorkDir("", s.cfg.DefaultWorkDir)
		if err != nil {
			return err
		}
		if cmd.Env, err = s.buildEnv(nil, workDir); err != nil {
			return err
		}
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := runCommand(cmd); err != nil {
		return fmt.Errorf("warmup command failed: %w", err)
	}
	ms := float64(time.Since(start).Milliseconds())
	s.mu.Lock()
	s.warmupMS = ms
	s.mu.Unlock()
	s.logger.Info("seed warmup complete", slog.Float64("warmup_ms", ms))
	return nil
}

// Handler returns the HTTP handler for the sandbox agent.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("POST /warm", s.handleWarm)
	mux.HandleFunc("GET /warm/status", s.handleWarmStatus)
	mux.HandleFunc("POST /dispatch", s.handleDispatch)
	mux.HandleFunc("POST /exec", s.handleExec)
	mux.HandleFunc("GET /exec/{exec_id}/logs", s.handleExecLogs)
	mux.HandleFunc("POST /exec/{exec_id}/cancel", s.handleExecCancel)
	mux.HandleFunc("GET /files", s.readFiles(execapi.ValidateRelPath, s.handleFile))
	mux.HandleFunc("GET /files/list", s.readFiles(execapi.ValidateGlobOrRelPath, s.handleFileList))
	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	started := s.runnerStarted
	warming := s.warming
	execUsed := s.execUsed
	execRunning := s.execRunning
	pid := s.runnerPID
	warmupMS := s.warmupMS
	metaCopy := make(map[string]any, len(s.meta))
	maps.Copy(metaCopy, s.meta)
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"warmup_ms":      warmupMS,
		"warming":        warming,
		"runner_started": started,
		"runner_pid":     pid,
		"exec_used":      execUsed,
		"exec_running":   execRunning,
		"meta":           metaCopy,
	})
}

type warmRequest struct {
	Revision string            `json:"revision,omitempty"`
	Env      map[string]string `json:"env,omitempty"`
}

// tailBuffer retains at most maxBytes of the most recent bytes written to it.
type tailBuffer struct {
	max int
	buf bytes.Buffer
}

func (tb *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if len(p) >= tb.max {
		tb.buf.Reset()
		tb.buf.Write(p[len(p)-tb.max:])
		return n, nil
	}
	if tb.buf.Len()+len(p) > tb.max {
		drop := tb.buf.Len() + len(p) - tb.max
		tb.buf.Next(drop)
	}
	tb.buf.Write(p)
	return n, nil
}

func (s *Server) handleWarm(w http.ResponseWriter, r *http.Request) {
	warmCmd := strings.TrimSpace(s.cfg.WarmCmd)
	if warmCmd == "" {
		warmCmd = strings.TrimSpace(s.cfg.WarmupCmd)
	}
	if warmCmd == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"ok":    false,
			"error": "no --warm-cmd or --warmup-cmd configured on agent",
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"ok": false, "error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	var req warmRequest
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
			return
		}
	}
	rev := strings.TrimSpace(req.Revision)
	if rev != "" && (!safeRevisionRe.MatchString(rev) || strings.Contains(rev, "..")) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid revision"})
		return
	}
	if rev == "" && s.cfg.WarmGitSync {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "revision is required with --warm-git-sync"})
		return
	}

	extra := make(map[string]string, len(req.Env)+2)
	for k, v := range req.Env {
		extra[k] = v
	}
	if rev != "" {
		extra["TARGET_REVISION"] = rev
		extra["ATE_TARGET_REVISION"] = rev
	}
	workDir, err := validateAndCreateWorkDir("", s.cfg.DefaultWorkDir)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	env, err := s.buildEnv(extra, workDir)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	s.mu.Lock()
	if s.runnerStarted {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":    false,
			"error": "runner already started in this actor; refusing to warm",
		})
		return
	}
	if s.execUsed {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":    false,
			"error": "actor was used by a remote exec session; refusing to warm",
		})
		return
	}
	if s.warming {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":    false,
			"error": "warm already in progress",
		})
		return
	}
	if s.filesReading > 0 {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": filesReadingReason})
		return
	}
	s.warming = true
	s.warmStatus = "running"
	s.warmRevision = rev
	s.warmErr = ""
	s.warmStderr = ""
	s.mu.Unlock()

	go s.runWarmAsync(context.Background(), warmCmd, s.warmRepoURL(req.Env), rev, env)

	writeJSON(w, http.StatusAccepted, map[string]any{
		"ok":       true,
		"status":   "running",
		"revision": rev,
	})
}

func (s *Server) runWarmAsync(ctx context.Context, warmCmd, repoURL, rev string, env []string) {
	start := time.Now()
	errTail := &tailBuffer{max: maxWarmErrBytes}
	err := s.runWarm(ctx, warmCmd, repoURL, rev, env, errTail)
	dur := time.Since(start)
	nowStr := time.Now().UTC().Format(time.RFC3339)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.warming = false
	s.warmupMS = float64(dur.Milliseconds())
	if err != nil {
		s.warmStatus = "failed"
		s.warmErr = err.Error()
		s.warmStderr = strings.TrimSpace(errTail.buf.String())
		s.logger.Error("incremental warm failed",
			slog.String("revision", rev),
			slog.Duration("duration", dur),
			slog.String("error", err.Error()),
			slog.String("stderr_tail", s.warmStderr),
		)
		return
	}
	s.warmStatus = "succeeded"
	if s.meta == nil {
		s.meta = map[string]any{}
	}
	if rev != "" {
		s.meta["revision"] = rev
	}
	s.meta["warmed_at"] = nowStr
	s.logger.Info("incremental warm complete",
		slog.String("revision", rev),
		slog.Duration("duration", dur),
	)
}

// runWarm syncs the workspace, if configured, and runs the warm command. It writes the details of
// a failure to errTail.
func (s *Server) runWarm(ctx context.Context, warmCmd, repoURL, rev string, env []string, errTail io.Writer) error {
	if s.cfg.WarmGitSync {
		if err := s.syncWarmWorkspace(ctx, repoURL, rev, env); err != nil {
			// Clients read a limited part of /warm/status, so keep the long text in the tail.
			_, _ = io.WriteString(errTail, err.Error())
			return errors.New("git sync failed")
		}
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", "-eu", "-c", warmCmd)
	if s.cfg.WorkspaceDir != "" {
		if _, statErr := os.Stat(s.cfg.WorkspaceDir); statErr == nil {
			cmd.Dir = s.cfg.WorkspaceDir
		}
	}
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = io.MultiWriter(os.Stderr, errTail)
	return runCommand(cmd)
}

func (s *Server) handleWarmStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	st := s.warmStatus
	rev := s.warmRevision
	errMsg := s.warmErr
	stderrTail := s.warmStderr
	durMS := s.warmupMS
	started := s.runnerStarted
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             st != "failed",
		"status":         st,
		"revision":       rev,
		"duration_ms":    durMS,
		"error":          errMsg,
		"stderr_tail":    stderrTail,
		"runner_started": started,
	})
}

func validateAndCreateWorkDir(raw, fallback string) (string, error) {
	val := strings.TrimSpace(raw)
	if val == "" {
		val = fallback
	}
	if strings.ContainsRune(val, 0) {
		return "", errors.New("work_dir must not contain NUL bytes")
	}
	clean := filepath.Clean(val)
	if !filepath.IsAbs(clean) || (clean != "/tmp" && !strings.HasPrefix(clean, "/tmp/")) {
		return "", fmt.Errorf("work_dir must stay under /tmp/: %q", raw)
	}
	if err := os.MkdirAll(clean, 0o755); err != nil {
		return "", fmt.Errorf("create work_dir: %w", err)
	}
	resolvedTmp, err := filepath.EvalSymlinks("/tmp")
	if err != nil {
		resolvedTmp = "/tmp"
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", fmt.Errorf("resolve work_dir: %w", err)
	}
	if resolved != resolvedTmp && !strings.HasPrefix(resolved, resolvedTmp+string(os.PathSeparator)) {
		return "", fmt.Errorf("work_dir resolves outside /tmp: %q", raw)
	}
	return resolved, nil
}

func validateExtraEnv(extra map[string]string) error {
	for k, v := range extra {
		if !validEnvKeyRe.MatchString(k) {
			return fmt.Errorf("invalid env key %q", k)
		}
		if strings.ContainsRune(v, 0) {
			return fmt.Errorf("env value for %q contains NUL byte", k)
		}
		if reservedEnvKeys[k] {
			return fmt.Errorf("env key %q is reserved", k)
		}
	}
	return nil
}

func (s *Server) buildCombinedCA() (string, error) {
	egressPEM, err := os.ReadFile(s.cfg.EgressMITMCA)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Stat(s.cfg.SystemCABundle); statErr == nil {
				return s.cfg.SystemCABundle, nil
			}
			return "", nil
		}
		return "", fmt.Errorf("read egress CA %s: %w", s.cfg.EgressMITMCA, err)
	}
	var parts []string
	if sysPEM, err := os.ReadFile(s.cfg.SystemCABundle); err == nil {
		if trimmed := strings.TrimSpace(string(sysPEM)); trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	if trimmed := strings.TrimSpace(string(egressPEM)); trimmed != "" {
		parts = append(parts, trimmed)
	}
	if len(parts) == 0 {
		return "", nil
	}
	caDir := filepath.Dir(s.cfg.CombinedCABundle)
	if err := os.MkdirAll(caDir, 0o700); err != nil {
		return "", fmt.Errorf("create CA dir: %w", err)
	}
	tmpFile, err := os.CreateTemp(caDir, "ca-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp CA bundle: %w", err)
	}
	tmpName := tmpFile.Name()
	content := strings.Join(parts, "\n\n") + "\n"
	if _, err := tmpFile.WriteString(content); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("write temp CA bundle: %w", err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("chmod CA bundle: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", err
	}
	if err := os.Rename(tmpName, s.cfg.CombinedCABundle); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("rename CA bundle: %w", err)
	}
	return s.cfg.CombinedCABundle, nil
}

// baseEnv returns the container environment, or the minimal baseline with SanitizeEnv.
func (s *Server) baseEnv() map[string]string {
	base := make(map[string]string)
	if s.cfg.SanitizeEnv {
		maps.Copy(base, sanitizedEnvDefaults)
		for _, k := range sanitizedEnvKeys {
			if v := os.Getenv(k); v != "" {
				base[k] = v
			}
		}
		return base
	}
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			base[k] = v
		}
	}
	return base
}

// buildEnv layers base, WarmEnv, per-request extra, and policy-controlled variables, in
// increasing precedence. The warm command and the runner both use it.
func (s *Server) buildEnv(extra map[string]string, workDir string) ([]string, error) {
	if err := s.cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateExtraEnv(extra); err != nil {
		return nil, err
	}
	merged := s.baseEnv()
	// Agent configuration, not part of the environment it describes.
	delete(merged, WarmEnvVar)
	delete(merged, SanitizeEnvVar)
	delete(merged, WarmGitSyncEnvVar)
	delete(merged, WarmGitDepthEnvVar)
	delete(merged, AllowFileRootsEnvVar)
	maps.Copy(merged, s.cfg.WarmEnv)
	maps.Copy(merged, extra)
	// Policy-controlled variables always win after user extras.
	bundle, err := s.buildCombinedCA()
	if err != nil {
		return nil, err
	}
	if bundle != "" {
		merged["SSL_CERT_FILE"] = bundle
		merged["GIT_SSL_CAINFO"] = bundle
		merged["CURL_CA_BUNDLE"] = bundle
		merged["REQUESTS_CA_BUNDLE"] = bundle
	}
	if _, err := os.Stat(s.cfg.EgressMITMCA); err == nil {
		merged["NODE_EXTRA_CA_CERTS"] = s.cfg.EgressMITMCA
	}
	if _, ok := merged["HOME"]; !ok {
		merged["HOME"] = "/tmp"
	}
	merged["RUNNER_WORKDIR"] = workDir

	out := make([]string, 0, len(merged))
	for k, v := range merged {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return out, nil
}

func (s *Server) startProcess(w http.ResponseWriter, runnerName string, argv []string, rawWorkDir string, procDir string, extraEnv map[string]string) {
	if len(argv) == 0 || !filepath.IsAbs(argv[0]) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "command[0] must be an absolute executable path"})
		return
	}
	for _, a := range argv {
		if strings.ContainsRune(a, 0) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "command arguments must not contain NUL bytes"})
			return
		}
	}
	if _, err := os.Stat(argv[0]); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": fmt.Sprintf("runner binary missing: %s", argv[0])})
		return
	}
	workDir, err := validateAndCreateWorkDir(rawWorkDir, s.cfg.DefaultWorkDir)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	env, err := s.buildEnv(extraEnv, workDir)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	s.mu.Lock()
	if s.warming {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":    false,
			"error": "warm in progress in this actor",
		})
		return
	}
	if s.execUsed {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":    false,
			"error": "actor was used by a remote exec session",
		})
		return
	}
	if s.runnerStarted {
		pid := s.runnerPID
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"ok":         false,
			"error":      "runner already started in this single-use actor",
			"runner_pid": pid,
		})
		return
	}
	if s.filesReading > 0 {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": filesReadingReason})
		return
	}
	s.runnerStarted = true
	s.mu.Unlock()

	cmd := exec.Command(argv[0], argv[1:]...)
	if procDir != "" {
		if _, err := os.Stat(procDir); err == nil {
			cmd.Dir = procDir
		}
	}
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := startCommand(cmd); err != nil {
		s.resetStarted()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}

	pid := cmd.Process.Pid
	s.mu.Lock()
	s.runnerPID = pid
	s.runnerName = runnerName
	s.mu.Unlock()

	s.logger.Info("runner started", slog.String("runner", runnerName), slog.Int("pid", pid))
	writeJSON(w, http.StatusAccepted, map[string]any{
		"ok":          true,
		"runner_pid":  pid,
		"runner_name": runnerName,
	})
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	go func() {
		err := waitCommand(cmd)
		code := 0
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				code = exitErr.ExitCode()
			} else {
				code = 1
			}
		}
		s.logger.Info("runner exited", slog.String("runner", runnerName), slog.Int("pid", pid), slog.Int("exit_code", code))
		time.Sleep(250 * time.Millisecond)
		s.exitFn(code)
	}()
}

func (s *Server) resetStarted() {
	s.mu.Lock()
	s.runnerStarted = false
	s.mu.Unlock()
}

func (s *Server) handleDispatch(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"ok": false, "error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var req provider.Bootstrap
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
		return
	}
	if req.RunnerName != "" && !safeRunnerNameRe.MatchString(req.RunnerName) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid runner_name"})
		return
	}
	procDir := s.cfg.RunnerDir
	if len(req.Command) > 0 && req.Command[0] != s.cfg.RunnerBinary {
		procDir = ""
	}
	s.startProcess(w, req.RunnerName, req.Command, req.WorkDir, procDir, req.Env)
}
