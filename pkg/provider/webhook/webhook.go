// Package webhook implements a neutral, SCM/CI-agnostic provider.Provider backed by an
// authenticated HTTP API. Any CI system (GitLab, Buildkite, Forgejo, Jenkins, merge queues,
// or curl smoke tests) can trigger ephemeral Agent Substrate golden-snapshot runners via
// POST /v1/jobs.
//
// Authentication modes (configured via SecretDir):
//   - Bearer token (files: token / webhook-token): Authorization: Bearer <token>
//   - Versioned HMAC-SHA256 (files: hmac-secret / webhook-secret):
//     Headers: X-Timestamp (RFC3339 or Unix seconds), X-Delivery-Id (unique),
//     X-Signature-256: sha256=<hex(HMAC-SHA256(secret, canonical))>
//     Canonical string: "v1\n" + METHOD + "\n" + PATH + "\n" + TIMESTAMP + "\n" + DELIVERY_ID + "\n" + SHA256_HEX(BODY)
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

const (
	maxJobBodyBytes     = 128 * 1024
	maxJobIDLen         = 128
	hmacFreshnessWindow = 5 * time.Minute
	maxReplayEntries    = 4096
)

var safeRunnerNameRe = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z._-]{0,63}$`)

// Config configures the neutral webhook CI provider.
type Config struct {
	ListenAddr       string
	SecretDir        string
	RunnerWorkDir    string
	EgressHosts      []string
	MaxInFlightQueue int // max concurrent requests awaiting admission (default 16)
}

// Validate checks static webhook provider configuration.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("webhook listen addr is required")
	}
	if strings.TrimSpace(c.SecretDir) == "" {
		return errors.New("webhook secret dir is required")
	}
	return nil
}

// Auth holds bearer token and/or HMAC-SHA256 signing secret loaded from disk.
type Auth struct {
	BearerToken string
	HMACSecret  string
}

// LoadAuth reads webhook authentication material from a mounted Kubernetes Secret directory.
// Supported files: token / webhook-token (Bearer) and hmac-secret / webhook-secret (HMAC-SHA256).
func LoadAuth(dir string) (Auth, error) {
	if strings.TrimSpace(dir) == "" {
		return Auth{}, errors.New("webhook secret dir is required")
	}
	readField := func(names ...string) (string, error) {
		for _, name := range names {
			path := filepath.Join(dir, name)
			b, err := os.ReadFile(path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return "", fmt.Errorf("read %s: %w", path, err)
			}
			if v := strings.TrimSpace(string(b)); v != "" {
				return v, nil
			}
		}
		return "", nil
	}

	token, err := readField("token", "webhook-token")
	if err != nil {
		return Auth{}, err
	}
	hmacSecret, err := readField("hmac-secret", "webhook-secret")
	if err != nil {
		return Auth{}, err
	}
	if token == "" && hmacSecret == "" {
		return Auth{}, fmt.Errorf("no token or hmac-secret found in %s", dir)
	}
	return Auth{BearerToken: token, HMACSecret: hmacSecret}, nil
}

// ComputeSignature computes the v1 canonical HMAC-SHA256 signature header value ("sha256=<hex>").
func ComputeSignature(secret, method, canonicalPath, timestamp, deliveryID string, body []byte) string {
	bodySum := sha256.Sum256(body)
	canonical := strings.Join([]string{
		"v1",
		strings.ToUpper(method),
		canonicalPath,
		timestamp,
		deliveryID,
		hex.EncodeToString(bodySum[:]),
	}, "\n")
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(canonical))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// JobRequest is the JSON payload accepted by POST /v1/jobs.
type JobRequest struct {
	JobID   string            `json:"job_id,omitempty"`
	Command []string          `json:"command"`
	Env     map[string]string `json:"env,omitempty"`
	WorkDir string            `json:"work_dir,omitempty"`
}

// Provider implements provider.Provider via an authenticated HTTP API.
type Provider struct {
	cfg     Config
	auth    Auth
	logger  *slog.Logger
	onReady func(bool)
	now     func() time.Time

	admissionSem chan struct{}
	dispatchGate chan struct{} // capacity 1 channel for cancellation-aware handoff serialization
	pendingReq   *JobRequest
	lastSpawned  string

	replayMu sync.Mutex
	seenIDs  map[string]time.Time
}

// New constructs a webhook Provider.
func New(cfg Config, logger *slog.Logger, onReady func(bool)) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.RunnerWorkDir == "" {
		cfg.RunnerWorkDir = "/tmp/runner-work"
	}
	if cfg.MaxInFlightQueue <= 0 {
		cfg.MaxInFlightQueue = 16
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	auth, err := LoadAuth(cfg.SecretDir)
	if err != nil {
		return nil, err
	}
	return &Provider{
		cfg:          cfg,
		auth:         auth,
		logger:       logger,
		onReady:      onReady,
		now:          time.Now,
		admissionSem: make(chan struct{}, cfg.MaxInFlightQueue),
		dispatchGate: make(chan struct{}, 1),
		seenIDs:      make(map[string]time.Time),
	}, nil
}

// Name returns "webhook".
func (p *Provider) Name() string { return "webhook" }

// DefaultEgressHosts returns configured egress hosts (none by default for strict zero-egress sandboxes).
func (p *Provider) DefaultEgressHosts() []string {
	return append([]string(nil), p.cfg.EgressHosts...)
}

// MintBootstrap returns the Bootstrap payload for the currently dispatching webhook job.
func (p *Provider) MintBootstrap(_ context.Context, runnerName string) (provider.Bootstrap, error) {
	if p.pendingReq == nil {
		return provider.Bootstrap{}, errors.New("no pending webhook job to bootstrap")
	}
	req := p.pendingReq
	p.lastSpawned = runnerName

	workDir := strings.TrimSpace(req.WorkDir)
	if workDir == "" {
		workDir = p.cfg.RunnerWorkDir
	}
	env := make(map[string]string, len(req.Env)+1)
	for k, v := range req.Env {
		env[k] = v
	}
	if req.JobID != "" {
		env["ATE_CI_JOB_ID"] = req.JobID
	}
	return provider.Bootstrap{
		RunnerName: runnerName,
		Command:    append([]string(nil), req.Command...),
		WorkDir:    workDir,
		Env:        env,
	}, nil
}

// Handler returns the HTTP handler bound to handler (exposed for unit tests).
func (p *Provider) Handler(handler provider.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		p.handleCreateJob(w, r, handler)
	})
	mux.HandleFunc("POST /v1/jobs/{runner}/complete", func(w http.ResponseWriter, r *http.Request) {
		p.handleCompleteJob(w, r, handler)
	})
	mux.HandleFunc("DELETE /v1/jobs/{runner}", func(w http.ResponseWriter, r *http.Request) {
		p.handleDeleteJob(w, r, handler)
	})
	return mux
}

// Run binds the HTTP socket, marks readiness only after successful bind, and drains on ctx cancel.
func (p *Provider) Run(ctx context.Context, _ int, handler provider.Handler) error {
	ln, err := net.Listen("tcp", p.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen webhook %s: %w", p.cfg.ListenAddr, err)
	}
	srv := &http.Server{
		Handler:           p.Handler(handler),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		p.logger.Info("listening for webhook CI jobs", slog.String("addr", ln.Addr().String()))
		if p.onReady != nil {
			p.onReady(true)
		}
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		if p.onReady != nil {
			p.onReady(false)
		}
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		return nil
	case err := <-errCh:
		if p.onReady != nil {
			p.onReady(false)
		}
		return err
	}
}

func (p *Provider) checkBearer(r *http.Request) bool {
	if p.auth.BearerToken == "" {
		return false
	}
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	tok, ok := strings.CutPrefix(hdr, "Bearer ")
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(tok), []byte(p.auth.BearerToken)) == 1
}

type authResult int

const (
	authOK authResult = iota
	authUnauthorized
	authReplay
)

func (p *Provider) authorizeRequest(r *http.Request, body []byte) authResult {
	if p.checkBearer(r) {
		return authOK
	}
	if p.auth.HMACSecret == "" {
		return authUnauthorized
	}

	sigHdr := strings.TrimSpace(r.Header.Get("X-Signature-256"))
	tsHdr := strings.TrimSpace(r.Header.Get("X-Timestamp"))
	deliveryID := strings.TrimSpace(r.Header.Get("X-Delivery-Id"))
	if sigHdr == "" || tsHdr == "" || deliveryID == "" || len(deliveryID) > 128 {
		return authUnauthorized
	}

	ts, ok := parseTimestamp(tsHdr)
	if !ok {
		return authUnauthorized
	}
	now := p.now()
	if now.Sub(ts) > hmacFreshnessWindow || ts.Sub(now) > hmacFreshnessWindow {
		return authUnauthorized
	}

	expected := ComputeSignature(p.auth.HMACSecret, r.Method, r.URL.Path, tsHdr, deliveryID, body)
	if subtle.ConstantTimeCompare([]byte(sigHdr), []byte(expected)) != 1 {
		return authUnauthorized
	}

	if !p.recordDeliveryID(deliveryID, now) {
		return authReplay
	}
	return authOK
}

func parseTimestamp(raw string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	if sec, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return time.Unix(sec, 0).UTC(), true
	}
	return time.Time{}, false
}

func (p *Provider) recordDeliveryID(id string, now time.Time) bool {
	p.replayMu.Lock()
	defer p.replayMu.Unlock()
	cutoff := now.Add(-hmacFreshnessWindow)
	if len(p.seenIDs) >= maxReplayEntries {
		for k, seenAt := range p.seenIDs {
			if seenAt.Before(cutoff) {
				delete(p.seenIDs, k)
			}
		}
	}
	if seenAt, exists := p.seenIDs[id]; exists && !seenAt.Before(cutoff) {
		return false
	}
	p.seenIDs[id] = now
	return true
}

func readBoundedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, "request body too large"
		}
		return nil, http.StatusBadRequest, "failed to read request body"
	}
	return body, 0, ""
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (p *Provider) handleCreateJob(w http.ResponseWriter, r *http.Request, handler provider.Handler) {
	// Reject unauthenticated requests early when only Bearer auth is configured.
	if p.auth.HMACSecret == "" && !p.checkBearer(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	}
	body, errStatus, errMsg := readBoundedBody(w, r)
	if errStatus != 0 {
		writeJSON(w, errStatus, map[string]any{"ok": false, "error": errMsg})
		return
	}
	switch p.authorizeRequest(r, body) {
	case authUnauthorized:
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	case authReplay:
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": "duplicate delivery id"})
		return
	}

	var req JobRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
		return
	}
	if len(req.JobID) > maxJobIDLen {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "job_id exceeds maximum length"})
		return
	}
	if len(req.Command) == 0 || !filepath.IsAbs(req.Command[0]) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "command[0] must be an absolute path"})
		return
	}
	if req.WorkDir != "" {
		clean := filepath.Clean(req.WorkDir)
		if !filepath.IsAbs(clean) || (clean != "/tmp" && !strings.HasPrefix(clean, "/tmp/")) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "work_dir must stay under /tmp/"})
			return
		}
	}

	// Bounded non-blocking admission queue prevents goroutine pileup (H9).
	select {
	case p.admissionSem <- struct{}{}:
		defer func() { <-p.admissionSem }()
	default:
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": "admission queue full"})
		return
	}

	// Cancellation-aware handoff serialization.
	select {
	case p.dispatchGate <- struct{}{}:
	case <-r.Context().Done():
		writeJSON(w, http.StatusRequestTimeout, map[string]any{"ok": false, "error": "request cancelled"})
		return
	}
	p.pendingReq = &req
	p.lastSpawned = ""
	err := handler.HandleEvent(r.Context(), provider.Event{SpawnRequests: 1})
	runnerName := p.lastSpawned
	p.pendingReq = nil
	p.lastSpawned = ""
	<-p.dispatchGate

	if err != nil {
		if errors.Is(err, provider.ErrAtCapacity) {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{"ok": false, "error": "runner pool at capacity"})
			return
		}
		p.logger.Warn("webhook job spawn failed", slog.String("job_id", req.JobID), slog.String("error", err.Error()))
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": "failed to spawn runner"})
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"ok":          true,
		"runner_name": runnerName,
		"job_id":      req.JobID,
	})
}

func (p *Provider) handleCompleteJob(w http.ResponseWriter, r *http.Request, handler provider.Handler) {
	if p.auth.HMACSecret == "" && !p.checkBearer(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	}
	body, errStatus, errMsg := readBoundedBody(w, r)
	if errStatus != 0 {
		writeJSON(w, errStatus, map[string]any{"ok": false, "error": errMsg})
		return
	}
	switch p.authorizeRequest(r, body) {
	case authUnauthorized:
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	case authReplay:
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": "duplicate delivery id"})
		return
	}

	runner := r.PathValue("runner")
	if !safeRunnerNameRe.MatchString(runner) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid runner name"})
		return
	}
	var payload struct {
		JobID  string `json:"job_id"`
		Result string `json:"result"`
	}
	if len(bytesTrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &payload); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid JSON body"})
			return
		}
	}
	if len(payload.JobID) > maxJobIDLen {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "job_id exceeds maximum length"})
		return
	}
	if payload.Result == "" {
		payload.Result = "succeeded"
	}
	if err := handler.HandleEvent(r.Context(), provider.Event{
		Completed: []provider.JobCompleted{{RunnerName: runner, JobID: payload.JobID, Result: payload.Result}},
	}); err != nil {
		p.logger.Warn("webhook complete failed", slog.String("runner", runner), slog.String("error", err.Error()))
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": "failed to complete runner"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "runner_name": runner})
}

func (p *Provider) handleDeleteJob(w http.ResponseWriter, r *http.Request, handler provider.Handler) {
	if p.auth.HMACSecret == "" && !p.checkBearer(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	}
	body, errStatus, errMsg := readBoundedBody(w, r)
	if errStatus != 0 {
		writeJSON(w, errStatus, map[string]any{"ok": false, "error": errMsg})
		return
	}
	switch p.authorizeRequest(r, body) {
	case authUnauthorized:
		writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
		return
	case authReplay:
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": "duplicate delivery id"})
		return
	}

	runner := r.PathValue("runner")
	if !safeRunnerNameRe.MatchString(runner) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid runner name"})
		return
	}
	if err := handler.HandleEvent(r.Context(), provider.Event{
		Completed: []provider.JobCompleted{{RunnerName: runner, Result: "cancelled"}},
	}); err != nil {
		p.logger.Warn("webhook delete failed", slog.String("runner", runner), slog.String("error", err.Error()))
		writeJSON(w, http.StatusBadGateway, map[string]any{"ok": false, "error": "failed to delete runner"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "runner_name": runner})
}

func bytesTrimSpace(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

var _ provider.Provider = (*Provider)(nil)
