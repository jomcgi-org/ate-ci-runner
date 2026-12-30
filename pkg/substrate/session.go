package substrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

const (
	// The router ends a request after 60 seconds, so an upload must fail before that.
	startExecTimeout  = 55 * time.Second
	healthzTimeout    = 10 * time.Second
	pollExtraTimeout  = 15 * time.Second
	cancelExecTimeout = 15 * time.Second
	readFilesTimeout  = 45 * time.Second
	capacityRetryWait = 2 * time.Second
	// sessionReadyTimeout applies if the caller sets no deadline.
	sessionReadyTimeout = 2 * time.Minute
	// maxLogsResponse is well above the base64 size of one agent response.
	maxLogsResponse = 16 << 20
	// maxFileChunk limits the memory of one FetchFileChunk.
	maxFileChunk = 64 << 20
)

// ExecLogsResponse is the output of an exec from one offset on.
type ExecLogsResponse = execapi.LogsResponse

// SessionActorInfo describes a session actor that is ready for StartExec.
type SessionActorInfo struct {
	Name      string
	UID       string
	SourceTag string
	// Revision is the source revision of the warm snapshot, if the agent reports one.
	Revision string
}

// HealthzInfo is the state that the in-sandbox agent reports.
type HealthzInfo struct {
	OK            bool
	Warming       bool
	RunnerStarted bool
	ExecUsed      bool
	ExecRunning   bool
	Revision      string
}

// ErrNotAccepted marks a StartExec error that proves that the agent did not get the command, so
// it is safe to start it again.
var ErrNotAccepted = errors.New("the agent did not get the request")

// IsNotAccepted reports whether err proves that a command did not start: nothing was sent, or
// there is no such actor or no such endpoint. All other errors leave that open.
func IsNotAccepted(err error) bool {
	return errors.Is(err, ErrNotAccepted) || HTTPStatus(err) == http.StatusNotFound
}

// HTTPStatusError is an unexpected response of the router or of the in-sandbox agent.
type HTTPStatusError struct {
	StatusCode int
	Message    string
	// FromAgent is true if the body is a JSON error of the agent API, so a handler of the agent refused
	// the request. It is false for errors of the router and for an endpoint that the agent does not have.
	FromAgent bool
	// IsDirectory is true if the agent refused to read a directory as a file.
	IsDirectory bool
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// HTTPStatus returns the status code of an HTTPStatusError in the chain of err, or 0.
func HTTPStatus(err error) int {
	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode
	}
	return 0
}

// IsResourceExhausted reports whether err means that no worker has room for the actor.
func IsResourceExhausted(err error) bool {
	var gs interface{ GRPCStatus() *status.Status }
	return errors.As(err, &gs) && gs.GRPCStatus().Code() == codes.ResourceExhausted
}

// CreateSessionActor forks a long-lived session actor from seed and waits until its agent
// answers. It deletes the actor again if any step fails.
func (c *Client) CreateSessionActor(ctx context.Context, actorName string, seed SeedRef) (SessionActorInfo, error) {
	uid, rollback, err := c.createActor(ctx, actorName, seed)
	if err != nil {
		return SessionActorInfo{}, err
	}
	health, err := c.ResumeSessionActor(ctx, actorName, 0)
	if err == nil && (health.RunnerStarted || health.ExecUsed) {
		err = fmt.Errorf("actor %s was forked from a snapshot that already ran a job", actorName)
	}
	if err != nil {
		rollback()
		return SessionActorInfo{}, err
	}
	return SessionActorInfo{Name: actorName, UID: uid, SourceTag: seed.SourceTag, Revision: health.Revision}, nil
}

// ResumeSessionActor resumes a session actor and waits until its agent answers. While the
// WorkerPool is full it retries for capacityWait, or until ctx ends if that is 0, so that an
// autoscaler can add a worker.
func (c *Client) ResumeSessionActor(ctx context.Context, actorName string, capacityWait time.Duration) (HealthzInfo, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sessionReadyTimeout)
		defer cancel()
	}
	start := time.Now()
	for {
		_, err := c.control.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: c.actorRef(actorName)})
		if err == nil {
			break
		}
		err = fmt.Errorf("resume actor %s: %w", actorName, err)
		if !IsResourceExhausted(err) || (capacityWait > 0 && time.Since(start)+capacityRetryWait > capacityWait) {
			return HealthzInfo{}, err
		}
		if !sleep(ctx, capacityRetryWait) {
			return HealthzInfo{}, err
		}
	}
	return c.waitHealthy(ctx, actorName)
}

func (c *Client) waitHealthy(ctx context.Context, actorName string) (HealthzInfo, error) {
	delay := 100 * time.Millisecond
	for {
		info, err := c.HealthzActor(ctx, actorName)
		if err == nil && info.OK {
			return info, nil
		}
		if err == nil {
			err = errors.New("agent reported ok=false")
		}
		err = fmt.Errorf("wait for agent of %s: %w", actorName, err)
		// The router rejects this client; no retry can change that.
		if code := HTTPStatus(err); code == http.StatusUnauthorized || code == http.StatusForbidden {
			return HealthzInfo{}, err
		}
		if !sleep(ctx, delay) {
			return HealthzInfo{}, err
		}
		delay = min(2*delay, 2*time.Second)
	}
}

// SuspendSessionActor checkpoints an idle session actor and frees its worker. The upload of the
// snapshot continues in the background.
func (c *Client) SuspendSessionActor(ctx context.Context, actorName string) error {
	_, err := c.control.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor:   c.actorRef(actorName),
		Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
	})
	if err != nil {
		return fmt.Errorf("suspend actor %s: %w", actorName, err)
	}
	return nil
}

// HealthzActor reads the state of the agent in an actor.
func (c *Client) HealthzActor(ctx context.Context, actorName string) (HealthzInfo, error) {
	var raw struct {
		OK            bool `json:"ok"`
		Warming       bool `json:"warming"`
		RunnerStarted bool `json:"runner_started"`
		ExecUsed      bool `json:"exec_used"`
		ExecRunning   bool `json:"exec_running"`
		Meta          struct {
			Revision any `json:"revision"` // operator-supplied metadata, so not always a string
		} `json:"meta"`
	}
	if err := c.actorRequest(ctx, healthzTimeout, http.MethodGet, actorName, "/healthz", "", nil, &raw); err != nil {
		return HealthzInfo{}, err
	}
	revision, _ := raw.Meta.Revision.(string)
	return HealthzInfo{
		OK: raw.OK, Warming: raw.Warming, RunnerStarted: raw.RunnerStarted,
		ExecUsed: raw.ExecUsed, ExecRunning: raw.ExecRunning, Revision: revision,
	}, nil
}

// StartExec uploads an exec request and returns as soon as the agent accepted it. It never
// retries, because the agent may have started the command before the connection failed. See
// IsNotAccepted for the errors that rule this out.
func (c *Client) StartExec(ctx context.Context, actorName, contentType string, body io.Reader) (string, error) {
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	var res execapi.StartResponse
	if err := c.actorRequest(ctx, startExecTimeout, http.MethodPost, actorName, "/exec", contentType, body, &res); err != nil {
		if !connected.Load() {
			err = fmt.Errorf("%w: %w", ErrNotAccepted, err)
		}
		return "", fmt.Errorf("start exec in %s: %w", actorName, err)
	}
	if res.ExecID == "" {
		return "", fmt.Errorf("start exec in %s: agent returned no exec_id", actorName)
	}
	return res.ExecID, nil
}

// PollExecLogs waits up to wait for output past offset. The same offset always returns the same
// output, so the caller can repeat a failed poll. It sends only one request, because only the
// caller knows how long it wants to retry.
func (c *Client) PollExecLogs(ctx context.Context, actorName, execID string, offset int, wait time.Duration) (ExecLogsResponse, error) {
	wait = min(max(wait, 0), execapi.MaxLogWait)
	query := url.Values{
		"offset": {strconv.Itoa(offset)},
		"wait":   {strconv.Itoa(int(wait / time.Second))},
	}
	path := "/exec/" + url.PathEscape(execID) + "/logs?" + query.Encode()
	var res ExecLogsResponse
	if err := c.actorRequest(ctx, wait+pollExtraTimeout, http.MethodGet, actorName, path, "", nil, &res); err != nil {
		return ExecLogsResponse{}, fmt.Errorf("read exec output of %s: %w", actorName, err)
	}
	return res, nil
}

// CancelExec kills an exec. It returns nil only after the agent confirmed that it ended.
func (c *Client) CancelExec(ctx context.Context, actorName, execID string) error {
	var res struct {
		Done bool `json:"done"`
	}
	path := "/exec/" + url.PathEscape(execID) + "/cancel"
	if err := c.actorRequest(ctx, cancelExecTimeout, http.MethodPost, actorName, path, "", nil, &res); err != nil {
		return fmt.Errorf("cancel exec in %s: %w", actorName, err)
	}
	if !res.Done {
		return fmt.Errorf("cancel exec in %s: the command did not stop", actorName)
	}
	return nil
}

// FileChunkResponse is a part of a file, and the description of the whole file.
type FileChunkResponse struct {
	execapi.FileInfo
	Data []byte
}

// FetchFileChunk reads the bytes start to end, both inclusive, of a file in the workspace. The part is
// shorter at the end of the file, and empty only for an empty file. With ifMatch, an ETag, it fails
// with status 412 if the file changed. It sends one request, and the caller can repeat it.
func (c *Client) FetchFileChunk(ctx context.Context, actorName, relPath string, start, end int64, ifMatch string, acceptZstd bool) (FileChunkResponse, error) {
	fail := func(err error) (FileChunkResponse, error) {
		return FileChunkResponse{}, fmt.Errorf("read file from %s: %w", actorName, err)
	}
	if start < 0 || end < start || end-start >= maxFileChunk {
		return fail(fmt.Errorf("invalid range %d-%d", start, end))
	}
	ctx, cancel := context.WithTimeout(ctx, readFilesTimeout)
	defer cancel()
	header := http.Header{"Range": {fmt.Sprintf("bytes=%d-%d", start, end)}, "Accept-Encoding": {"identity"}}
	if acceptZstd {
		header.Set("Accept-Encoding", execapi.EncodingZstd)
	}
	if ifMatch != "" {
		header.Set("If-Match", ifMatch)
	}
	resp, err := c.actorDo(ctx, http.MethodGet, actorName, "/files?"+url.Values{"path": {relPath}}.Encode(), header, nil)
	if err != nil {
		return fail(err)
	}
	defer resp.Body.Close()
	info, err := execapi.ParseFileInfo(resp.Header)
	if err != nil {
		return fail(err)
	}
	length := min(end+1, info.Size) - start
	switch {
	case resp.StatusCode == http.StatusOK && start == 0 && length == info.Size: // the whole file
	case resp.StatusCode == http.StatusPartialContent && length > 0 &&
		resp.Header.Get("Content-Range") == fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, info.Size):
	default:
		return fail(fmt.Errorf("the agent did not return the range %d-%d (status %d)", start, end, resp.StatusCode))
	}
	body := io.Reader(resp.Body)
	if resp.Header.Get("Content-Encoding") == execapi.EncodingZstd {
		dec, err := execapi.NewZstdReader(resp.Body)
		if err != nil {
			return fail(err)
		}
		defer dec.Close()
		body = dec
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(body, data); err != nil {
		return fail(fmt.Errorf("incomplete response: %w", err))
	}
	// Reading to the end also checks the end of the compressed stream.
	if n, err := io.CopyN(io.Discard, body, 1); n > 0 || !errors.Is(err, io.EOF) {
		return fail(errors.New("the response is longer than the range, or did not end cleanly"))
	}
	return FileChunkResponse{FileInfo: info, Data: data}, nil
}

// ListFiles lists the regular files that a file path, a directory, or a glob in the workspace names. It
// sends one request, and the caller can repeat it.
func (c *Client) ListFiles(ctx context.Context, actorName, relPath string) (execapi.FileListResponse, error) {
	var res execapi.FileListResponse
	path := "/files/list?" + url.Values{"path": {relPath}}.Encode()
	if err := c.actorRequest(ctx, readFilesTimeout, http.MethodGet, actorName, path, "", nil, &res); err != nil {
		return execapi.FileListResponse{}, fmt.Errorf("list files of %s: %w", actorName, err)
	}
	return res, nil
}

// actorRequest sends one request to the agent of an actor and decodes a 2xx JSON response.
func (c *Client) actorRequest(ctx context.Context, timeout time.Duration, method, actorName, path, contentType string, body io.Reader, out any) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	header := http.Header{}
	if contentType != "" {
		header.Set("Content-Type", contentType)
	}
	resp, err := c.actorDo(ctx, method, actorName, path, header, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxLogsResponse)).Decode(out); err != nil {
		return fmt.Errorf("decode response of %s %s: %w", method, strings.SplitN(path, "?", 2)[0], err)
	}
	return nil
}

// actorDo sends one request to the agent of an actor. Any status except 2xx is an HTTPStatusError. ctx
// must stay live until the caller has read the body.
func (c *Client) actorDo(ctx context.Context, method, actorName, path string, header http.Header, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.routerBaseURL+path, body)
	if err != nil {
		return nil, err
	}
	if sized, ok := body.(interface{ Size() int64 }); ok {
		req.ContentLength = sized.Size()
	}
	req.Header = header
	req.Header.Set(targetActorHeader, c.cfg.Atespace+"/"+actorName)
	req.Header.Set("User-Agent", "ate-ci-runner")
	resp, err := c.sessionHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		defer resp.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		statusErr := &HTTPStatusError{
			StatusCode:  resp.StatusCode,
			IsDirectory: resp.Header.Get(execapi.HeaderFileType) == execapi.FileTypeDirectory,
		}
		var agentErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(msg, &agentErr) == nil && agentErr.Error != "" {
			msg, statusErr.FromAgent = []byte(agentErr.Error), true
		}
		statusErr.Message = strings.TrimSpace(string(msg))
		return nil, statusErr
	}
	return resp, nil
}

// sleep waits for d and reports whether ctx is still live.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
