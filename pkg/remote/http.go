package remote

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

const (
	uploadTimeout = 10 * time.Minute
	// writeTimeout limits one write to the client. It is long, because a client that pipes
	// output into a pager stops reading for a while.
	writeTimeout      = 15 * time.Minute
	cancelExecTimeout = 10 * time.Second
	// startExecTimeout is a backstop. The runtime has a shorter limit for an upload.
	startExecTimeout = 2 * time.Minute
	minPollRetryWait = 250 * time.Millisecond
	maxPollRetryWait = 2 * time.Second
	maxControlBody   = 64 << 10
)

// errOutcomeUnknown says that a command may have run, so only the user can decide to repeat it.
var errOutcomeUnknown = errors.New("the answer to the start of the command was lost, so the command may have run; it was not started again")

// sessionView is the JSON form of a session.
type sessionView struct {
	ID           string    `json:"id"`
	Owner        string    `json:"owner,omitempty"`
	Actor        string    `json:"actor"`
	State        State     `json:"state"`
	SourceTag    string    `json:"source_tag"`
	SeedRevision string    `json:"seed_revision"`
	BaseSHA      string    `json:"base_sha"`
	LastUsedAt   time.Time `json:"last_used_at"`
	CreatedAt    time.Time `json:"created_at"`
}

func (s *session) view() sessionView {
	return sessionView{
		ID: s.id, Owner: s.owner, Actor: s.actor, State: s.state, SourceTag: s.sourceTag, SeedRevision: s.revision,
		BaseSHA: s.baseSHA, LastUsedAt: s.lastUsedAt.UTC(), CreatedAt: s.createdAt.UTC(),
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"ok": false, "error": msg})
}

// Handler returns the HTTP API.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions", c.control(true, c.handleList))
	mux.HandleFunc("GET /v1/sessions/{id}", c.control(true, c.handleGet))
	mux.HandleFunc("DELETE /v1/sessions/{id}", c.control(true, c.handleDelete))
	mux.HandleFunc("POST /v1/sessions/{id}/exec", c.handleExec)
	// Like exec, the files of a workspace are only for its owner, not for an admin.
	mux.HandleFunc("GET /v1/sessions/{id}/files", c.control(false, c.handleFiles))
	mux.HandleFunc("GET /v1/sessions/{id}/files/list", c.control(false, c.handleFileList))
	return rejectBrowsers(c.track(mux))
}

// beginRequest registers a request, so that a shutdown waits for it. It returns false once the
// controller is closed.
func (c *Controller) beginRequest() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.handlers.Add(1)
	return true
}

func (c *Controller) track(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !c.beginRequest() {
			writeError(w, http.StatusServiceUnavailable, errStopping.Error())
			return
		}
		defer c.handlers.Done()
		next.ServeHTTP(w, r)
	})
}

// rejectBrowsers refuses every request of a web page. A port-forward puts this API on the
// localhost of a developer, where any page they open, or a rebound DNS name, can reach it.
func rejectBrowsers(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		site := r.Header.Get("Sec-Fetch-Site")
		if r.Header.Get("Origin") != "" || (site != "" && site != "none") {
			writeError(w, http.StatusForbidden, "requests from web pages are not allowed")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// authorize checks the credentials against the digest of the complete body, or writes an error.
func (c *Controller) authorize(w http.ResponseWriter, r *http.Request, digest [sha256.Size]byte) bool {
	if c.auth.shared == nil {
		return true
	}
	switch c.auth.shared.Authorize(r, digest) {
	case webhook.AuthOK:
		return true
	case webhook.AuthReplay:
		writeError(w, http.StatusConflict, "duplicate delivery id")
	default:
		writeError(w, http.StatusUnauthorized, "unauthorized")
	}
	return false
}

// identify resolves the caller before the body is read, or writes an error.
func (c *Controller) identify(w http.ResponseWriter, r *http.Request) (principal, bool) {
	caller, denied := c.auth.identify(r)
	if denied == nil {
		return caller, true
	}
	if denied.reason != nil {
		c.logDenied(r, caller, denied.reason)
	}
	writeError(w, denied.status, denied.msg)
	return caller, false
}

func (c *Controller) logDenied(r *http.Request, caller principal, reason error) {
	c.logger.Info("remote request denied", slog.String("method", r.Method), slog.String("path", r.URL.Path),
		ownerAttr(caller.id), slog.String("reason", reason.Error()))
}

// requestedOwner returns the owner query parameter, or "" without one. It writes an error if the
// caller may not access the sessions of that owner.
func (c *Controller) requestedOwner(w http.ResponseWriter, r *http.Request, caller principal, adminAccess bool) (string, bool) {
	// A parameter that does not parse, repeats, or is empty must not fall back to the caller.
	query, err := url.ParseQuery(r.URL.RawQuery)
	owners, hasOwner := query["owner"]
	if err != nil || len(owners) > 1 || (hasOwner && owners[0] == "") {
		writeError(w, http.StatusBadRequest, "invalid query")
		return "", false
	}
	owner := query.Get("owner")
	if owner == "" || owner == caller.id || (adminAccess && caller.admin) {
		return owner, true
	}
	c.logDenied(r, caller, fmt.Errorf("no access to the sessions of %q", owner))
	writeError(w, http.StatusForbidden, "no access to the sessions of another user")
	return "", false
}

// control wraps the endpoints without a large body with authentication, the session ID check, and the
// check of the requested owner. With adminAccess, an admin may name another owner.
func (c *Controller) control(adminAccess bool, next func(w http.ResponseWriter, r *http.Request, caller principal, owner string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := c.identify(w, r)
		if !ok {
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxControlBody))
		if err != nil {
			writeError(w, http.StatusBadRequest, "failed to read request body")
			return
		}
		if !c.authorize(w, r, sha256.Sum256(body)) {
			return
		}
		if id := r.PathValue("id"); id != "" && !execapi.ValidSessionID(id) {
			writeError(w, http.StatusBadRequest, "invalid session id")
			return
		}
		if owner, ok := c.requestedOwner(w, r, caller, adminAccess); ok {
			next(w, r, caller, owner)
		}
	}
}

// targetKey names the session of a request: one of the caller, unless it asks for another owner.
func targetKey(r *http.Request, caller principal, owner string) sessionKey {
	return sessionKey{owner: cmp.Or(owner, caller.id), id: r.PathValue("id")}
}

func (c *Controller) handleList(w http.ResponseWriter, _ *http.Request, caller principal, owner string) {
	if !caller.admin {
		owner = caller.id
	}
	c.mu.Lock()
	views := make([]sessionView, 0, len(c.sessions))
	for _, s := range c.sessions {
		if s.owner == owner || (owner == "" && caller.admin) {
			views = append(views, s.view())
		}
	}
	c.mu.Unlock()
	slices.SortFunc(views, func(a, b sessionView) int {
		return cmp.Or(strings.Compare(a.Owner, b.Owner), strings.Compare(a.ID, b.ID))
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "sessions": views})
}

func (c *Controller) handleGet(w http.ResponseWriter, r *http.Request, caller principal, owner string) {
	c.mu.Lock()
	s := c.sessions[targetKey(r, caller, owner)]
	var view sessionView
	if s != nil {
		view = s.view()
	}
	c.mu.Unlock()
	if s == nil {
		writeError(w, http.StatusNotFound, errNotFound.Error())
		return
	}
	res := map[string]any{"ok": true, "session": view, "active_source_tag": ""}
	if seed, err := c.rt.ActiveSeed(r.Context()); err != nil {
		res["active_seed_error"] = err.Error()
	} else {
		res["active_source_tag"] = seed.SourceTag
	}
	writeJSON(w, http.StatusOK, res)
}

func (c *Controller) handleDelete(w http.ResponseWriter, r *http.Request, caller principal, owner string) {
	switch err := c.remove(r.Context(), targetKey(r, caller, owner)); {
	case err == nil:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, errSessionBusy):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusBadGateway, "the session is gone, but its actor was not deleted yet: "+err.Error())
	}
}

// receive stores the request body in dir and authenticates it. It writes the error response.
func (c *Controller) receive(w http.ResponseWriter, r *http.Request, dir string) (execapi.Request, bool) {
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(uploadTimeout))
	// The end of a request context does not interrupt a read of the body.
	defer context.AfterFunc(c.stopping, func() { _ = rc.SetReadDeadline(time.Now()) })()
	digest := sha256.New()
	limited := http.MaxBytesReader(w, r.Body, c.cfg.MaxBodyBytes)
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.TeeReader(limited, digest), limited}
	mr, err := r.MultipartReader()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return execapi.Request{}, false
	}
	req, err := execapi.ReadRequest(mr, dir)
	var maxErr *http.MaxBytesError
	if err == nil || !errors.As(err, &maxErr) {
		// The signature covers the bytes after the last part too. Reading to the end also lets
		// the server notice when the client disconnects.
		if _, drainErr := io.Copy(io.Discard, r.Body); drainErr != nil && err == nil {
			err = drainErr
		}
	}
	if err != nil && c.stopping.Err() != nil {
		writeError(w, http.StatusServiceUnavailable, errStopping.Error())
		return req, false
	}
	if errors.As(err, &maxErr) {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body is larger than %d bytes", maxErr.Limit))
		return req, false
	}
	// Authenticate before reporting details about the content.
	if !c.authorize(w, r, [sha256.Size]byte(digest.Sum(nil))) {
		return req, false
	}
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			c.logger.Error("store exec request failed", slog.String("error", err.Error()))
			writeError(w, http.StatusInternalServerError, "failed to store the request")
			return req, false
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return req, false
	}
	_ = rc.SetReadDeadline(time.Time{})
	return req, true
}

func (c *Controller) handleExec(w http.ResponseWriter, r *http.Request) {
	caller, ok := c.identify(w, r)
	if !ok {
		return
	}
	key := targetKey(r, caller, "")
	if !execapi.ValidSessionID(key.id) {
		writeError(w, http.StatusBadRequest, "invalid session id")
		return
	}
	// Not even an admin may run commands in the workspace of another user.
	if _, ok := c.requestedOwner(w, r, caller, false); !ok {
		return
	}
	select {
	case c.uploads <- struct{}{}:
	case <-r.Context().Done():
		return
	}
	releaseUpload := sync.OnceFunc(func() { <-c.uploads })
	defer releaseUpload()
	dir, err := os.MkdirTemp("", "ate-remote-")
	if err != nil {
		c.logger.Error("create upload directory failed", slog.String("error", err.Error()))
		writeError(w, http.StatusInternalServerError, "failed to store the request")
		return
	}
	defer os.RemoveAll(dir)
	req, ok := c.receive(w, r, dir)
	if !ok {
		return
	}
	req.Meta.Env = c.mergeEnv(req.Meta.Env)
	if req.Meta.WorkDir == "" {
		req.Meta.WorkDir = c.cfg.DefaultWorkDir
	}

	seed, seedErr := c.rt.ActiveSeed(r.Context())
	cl, err := c.claim(r.Context(), key, req.Meta, seed, seedErr)
	if err != nil {
		switch {
		case errors.Is(err, errSessionBusy):
			c.metrics.execs.WithLabelValues(resultRejected).Inc()
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, errAtCapacity), errors.Is(err, errUserAtCapacity):
			c.metrics.execs.WithLabelValues(resultRejected).Inc()
			if errors.Is(err, errAtCapacity) {
				c.metrics.ObserveCapacityExhausted(false)
			}
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusTooManyRequests, err.Error())
		default:
			c.metrics.execs.WithLabelValues(resultError).Inc()
			writeError(w, http.StatusServiceUnavailable, err.Error())
		}
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	out := newFrameWriter(w, cancel)
	stopPings := out.keepAlive(ctx, c.cfg.provisionPingPeriod)
	defer stopPings()
	uploaded := func() {
		_ = os.RemoveAll(dir)
		releaseUpload()
	}
	result, exit := c.runExec(ctx, cl, req, out, uploaded)
	c.metrics.execs.WithLabelValues(result).Inc()
	c.logger.Info("remote exec finished",
		slog.String("session", key.id),
		ownerAttr(key.owner),
		slog.String("result", result),
		slog.Int("exit_code", *exit.Code),
		slog.Int64("duration_ms", exit.DurationMS),
		slog.String("error", exit.Error),
	)
	stopPings()
	out.send(exit)
}

// mergeEnv returns the operator defaults with the variables of the request on top.
func (c *Controller) mergeEnv(env map[string]string) map[string]string {
	merged := maps.Clone(c.cfg.ExtraEnv)
	if merged == nil {
		return env
	}
	maps.Copy(merged, env)
	return merged
}

// runExec runs one command in a claimed session and ends the claim.
func (c *Controller) runExec(ctx context.Context, cl *claim, req execapi.Request, out *frameWriter, uploaded func()) (string, execapi.Frame) {
	status := func(msg string) { out.send(execapi.Frame{Type: execapi.FrameStatus, Message: msg}) }
	failed := func(err error) (string, execapi.Frame) {
		result := resultError
		if ctx.Err() != nil {
			result = resultCancelled
		}
		return result, exitFrame(execapi.ExitInfra, 0, err.Error())
	}
	if err := c.provision(ctx, cl, status); err != nil {
		return failed(fmt.Errorf("start session runner: %w", err))
	}
	s := cl.s
	if err := ctx.Err(); err != nil {
		c.release(ctx, s, true)
		return failed(err)
	}
	execID, err := c.startExec(ctx, s.actor, req)
	// Without proof that the agent did not get the command, a second start could run it twice.
	if err != nil && cl.mode != modeFork && ctx.Err() == nil && substrate.IsNotAccepted(err) {
		if err := c.replace(ctx, cl, err.Error(), status); err != nil {
			_ = c.drop(ctx, s)
			return failed(fmt.Errorf("start session runner: %w", err))
		}
		execID, err = c.startExec(ctx, s.actor, req)
	}
	uploaded()
	if err != nil {
		code := substrate.HTTPStatus(err)
		switch {
		case code == http.StatusNotFound:
			err = fmt.Errorf("%w (the agent in the seed image may be too old for remote exec)", err)
		case !substrate.IsNotAccepted(err) && !isRefusal(code):
			err = fmt.Errorf("%w: %w", errOutcomeUnknown, err)
		}
		// The agent refused the request itself, so the actor is still good. Otherwise the actor
		// is deleted, which also stops a command that it did start.
		c.release(ctx, s, code == http.StatusBadRequest || code == http.StatusRequestEntityTooLarge || isFileReadBusy(err))
		return failed(err)
	}
	c.mu.Lock()
	s.lastExecID = execID
	if req.Meta.BaseSHA != "" {
		s.baseSHA = req.Meta.BaseSHA
	}
	c.mu.Unlock()
	finished := func(frame execapi.Frame) execapi.Frame {
		frame.ExecID = execID
		return frame
	}

	last, err := c.follow(ctx, s.actor, execID, out)
	if ctx.Err() != nil {
		cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelExecTimeout)
		defer cancel()
		cancelErr := c.rt.CancelExec(cancelCtx, s.actor, execID)
		if cancelErr != nil {
			c.logger.Warn("cancel exec failed; deleting session", slog.String("session", s.id), ownerAttr(s.owner), slog.String("error", cancelErr.Error()))
		}
		c.release(ctx, s, cancelErr == nil)
		return resultCancelled, finished(exitFrame(execapi.ExitInfra, 0, "cancelled"))
	}
	if err != nil {
		c.release(ctx, s, false)
		return failed(fmt.Errorf("lost the session runner: %w", err))
	}
	c.release(ctx, s, true)
	result := resultSucceeded
	switch {
	case last.Error != "":
		result = resultError
	case last.ExitCode != 0:
		result = resultFailed
	}
	return result, finished(exitFrame(last.ExitCode, last.DurationMS, last.Error))
}

func exitFrame(code int, durationMS int64, errMsg string) execapi.Frame {
	return execapi.Frame{Type: execapi.FrameExit, Code: &code, DurationMS: durationMS, Error: errMsg}
}

// isFileReadBusy reports whether the agent explicitly refused to start a command because a file
// read is still active in the actor.
func isFileReadBusy(err error) bool {
	var refused *substrate.HTTPStatusError
	return errors.As(err, &refused) && refused.FromAgent &&
		refused.StatusCode == http.StatusConflict && refused.Message == execapi.FileReadBusyMessage
}

// startExec uploads the request. Each single attempt ignores a disconnected client (without the
// exec ID there is no way to cancel a command that the agent already started), but confirmed
// file-read busy refusals stop retrying as soon as the caller disconnects.
func (c *Controller) startExec(ctx context.Context, actor string, req execapi.Request) (string, error) {
	busyWindow := c.cfg.agentBusyTimeout
	if busyWindow <= 0 {
		busyWindow = 5 * time.Second
	}
	for busyUntil := time.Now().Add(busyWindow); ; {
		attemptCtx, cancel := c.detach(ctx, startExecTimeout)
		execID, err := c.startExecOnce(attemptCtx, actor, req)
		cancel()
		// The agent did not start the command, so it is safe to repeat the request unless the
		// caller already disconnected.
		if !isFileReadBusy(err) || ctx.Err() != nil || time.Now().After(busyUntil) {
			return execID, err
		}
		select {
		case <-ctx.Done():
			return execID, err
		case <-c.stopping.Done():
			return execID, err
		case <-time.After(minPollRetryWait):
		}
	}
}

func (c *Controller) startExecOnce(ctx context.Context, actor string, req execapi.Request) (string, error) {
	req.Meta.ForceFresh = false
	body, err := execapi.NewBody(req.Meta, req.BundlePath, req.DirtyPath)
	if err != nil {
		return "", err
	}
	defer body.Close()
	return c.rt.StartExec(ctx, actor, body.ContentType, body)
}

// isRefusal reports whether an HTTP status says that the request was read and turned down. A 408
// can come from a proxy after the agent got the request.
func isRefusal(code int) bool {
	return code >= 400 && code <= 499 && code != http.StatusRequestTimeout
}

// follow forwards the output of an exec until it ends. A poll with the same offset is safe to
// repeat, so after a failure it retries until pollFailureTimeout ends. That one deadline also
// cuts off a retry that gets no answer.
func (c *Controller) follow(ctx context.Context, actor, execID string, out *frameWriter) (substrate.ExecLogsResponse, error) {
	offset := 0
	var recoverBy time.Time // zero while polls succeed
	var retryWait time.Duration
	var lastErr error
	for {
		pollCtx, cancel, wait := ctx, context.CancelFunc(func() {}), execapi.DefaultLogWait
		if !recoverBy.IsZero() {
			// A retry asks for an immediate answer, so that a command without output does not
			// look like a lost actor.
			pollCtx, cancel = context.WithDeadline(ctx, recoverBy)
			wait = 0
		}
		res, err := c.rt.PollExecLogs(pollCtx, actor, execID, offset, wait)
		expired := pollCtx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		if err != nil {
			if code := substrate.HTTPStatus(err); code == http.StatusNotFound || code == http.StatusBadRequest {
				return res, err // the agent restarted and lost the exec
			}
			if recoverBy.IsZero() {
				recoverBy, retryWait = time.Now().Add(c.cfg.pollFailureTimeout), minPollRetryWait
			}
			if !expired {
				lastErr = err // says more than the end of the deadline
			}
			left := time.Until(recoverBy)
			if expired || left < minPollRetryWait {
				return res, fmt.Errorf("no output for %s: %w", c.cfg.pollFailureTimeout, lastErr)
			}
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-time.After(min(retryWait, left/2)): // leaves time for one more retry
			}
			retryWait = min(2*retryWait, maxPollRetryWait)
			continue
		}
		recoverBy = time.Time{}
		for _, chunk := range res.Chunks {
			typ := execapi.FrameOut
			if chunk.Stream == execapi.StreamErr {
				typ = execapi.FrameErr
			}
			out.send(execapi.Frame{Type: typ, Data: chunk.Data})
		}
		if res.Done {
			return res, nil
		}
		if len(res.Chunks) == 0 {
			out.send(execapi.Frame{Type: execapi.FramePing})
		}
		offset = res.NextOffset
	}
}

// frameWriter writes the NDJSON stream. A failed write cancels the exec.
type frameWriter struct {
	mu       sync.Mutex
	w        http.ResponseWriter
	rc       *http.ResponseController
	cancel   context.CancelFunc
	failed   bool
	lastSent time.Time
}

func newFrameWriter(w http.ResponseWriter, cancel context.CancelFunc) *frameWriter {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	return &frameWriter{w: w, rc: http.NewResponseController(w), cancel: cancel, lastSent: time.Now()}
}

func (f *frameWriter) send(frame execapi.Frame) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed {
		return
	}
	line, err := json.Marshal(frame)
	if err == nil {
		_ = f.rc.SetWriteDeadline(time.Now().Add(writeTimeout))
		_, err = f.w.Write(append(line, '\n'))
	}
	if err == nil {
		err = f.rc.Flush()
	}
	f.lastSent = time.Now()
	if err != nil {
		f.failed = true
		f.cancel()
	}
}

// keepAlive sends a ping whenever the stream was quiet for period, so that no proxy closes it
// while a runner starts. The returned function stops it and can be called more than once.
func (f *frameWriter) keepAlive(ctx context.Context, period time.Duration) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				f.mu.Lock()
				quiet := time.Since(f.lastSent) >= period
				f.mu.Unlock()
				if quiet {
					f.send(execapi.Frame{Type: execapi.FramePing})
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// Run serves the API and the background sweeps until ctx ends. It then cancels running
// commands, waits for all requests, and deletes all session actors. A Controller runs only once.
func (c *Controller) Run(ctx context.Context) error {
	lis, err := net.Listen("tcp", c.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen on remote API address: %w", err)
	}
	return c.serve(ctx, lis)
}

func (c *Controller) serve(ctx context.Context, lis net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	srv := &http.Server{
		Handler:           c.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	var sweeps sync.WaitGroup
	sweeps.Go(func() {
		ticker := time.NewTicker(c.cfg.ReapInterval)
		defer ticker.Stop()
		for {
			// The first sweep deletes the actors of an earlier instance.
			c.Reap(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	c.logger.Info("serving remote exec API", slog.String("addr", lis.Addr().String()))
	c.metrics.SetReady(true)

	var err error
	select {
	case <-ctx.Done():
	case err = <-serveErr:
	}
	c.metrics.SetReady(false)
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	cancel() // also ends the context of every request
	c.stop()
	shutCtx, done := context.WithTimeout(context.Background(), c.cfg.shutdownTimeout)
	defer done()
	if srv.Shutdown(shutCtx) != nil {
		_ = srv.Close() // unblocks requests that wait for a slow client
	}
	// Requests and sweeps own sessions, and can still create actors. Deleting the actors before
	// they end could leave one behind.
	c.handlers.Wait()
	sweeps.Wait()
	c.deleteAll(context.Background())
	return err
}
