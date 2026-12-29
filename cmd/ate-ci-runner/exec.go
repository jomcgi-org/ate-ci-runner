package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// Exit codes of `ate-ci-runner exec` that do not come from the remote command.
const (
	exitUsage   = 2
	exitTimeout = 124
)

const (
	// streamIdleTimeout ends a dead connection. The server sends a ping at least every
	// 20 seconds.
	streamIdleTimeout = 2 * time.Minute
	// busyRetryTimeout covers a previous exec of the session that is still being cancelled.
	busyRetryTimeout = 15 * time.Second
	maxErrorBody     = 64 << 10
)

var (
	errExecTimeout = errors.New("timed out")
	errStreamIdle  = errors.New("the server stopped responding")
)

// signalError is the cancellation cause after SIGINT or SIGTERM.
type signalError struct{ sig syscall.Signal }

func (e signalError) Error() string { return "stopped by " + e.sig.String() }

type execOptions struct {
	server, token, session, base, execDir string
	noSync, refresh, quiet                bool
	timeout                               time.Duration
	env                                   map[string]string
	command                               []string
}

func parseExecOptions(args []string, stderr io.Writer) (execOptions, error) {
	var opts execOptions
	var tokenFile string
	var envPairs envSliceFlag
	fs := flag.NewFlagSet("exec", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: ate-ci-runner exec [flags] -- <command> [args...]\n\n"+
			"Runs a command on a warm remote session that has the commits and changes of the local git working tree.\n"+
			"The exit code is the one of the command, 125 if it could not run, or 124 after --timeout.\n\n")
		fs.PrintDefaults()
	}
	fs.StringVar(&opts.server, "server", os.Getenv("ATE_REMOTE_SERVER"), "Base URL of the remote session API (default from ATE_REMOTE_SERVER)")
	// Not a flag default, because PrintDefaults would show the secret.
	fs.StringVar(&opts.token, "token", "", "Bearer token (default from ATE_REMOTE_TOKEN; other local users can see a flag, so prefer that or --token-file)")
	fs.StringVar(&tokenFile, "token-file", "", "File that holds the bearer token")
	fs.StringVar(&opts.session, "session", "", "Session ID (default: derived from the host, user, remote URL, worktree path, and branch)")
	fs.StringVar(&opts.base, "base", "origin/main", "Ref whose merge base with HEAD the remote workspace starts from")
	fs.BoolVar(&opts.noSync, "no-sync", false, "Run in the remote workspace as it is, and send no local state")
	fs.BoolVar(&opts.refresh, "refresh", false, "Replace the runner of the session with a new fork of the newest snapshot")
	fs.StringVar(&opts.execDir, "exec-dir", "", "Working directory of the command, relative to the repository root (default: the root)")
	fs.Var(&envPairs, "env", "KEY=VALUE env var for the command (repeatable)")
	fs.DurationVar(&opts.timeout, "timeout", 30*time.Minute, "Time limit for the whole exec, including the wait for a free runner")
	fs.BoolVar(&opts.quiet, "quiet", false, "Print only the output of the command, and errors")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	opts.command = fs.Args()
	var err error
	if opts.env, err = parseEnvPairs(envPairs); err != nil {
		return opts, err
	}
	if tokenFile != "" {
		if opts.token != "" {
			return opts, errors.New("set only one of --token and --token-file")
		}
		raw, err := os.ReadFile(tokenFile)
		if err != nil {
			return opts, fmt.Errorf("read --token-file: %w", err)
		}
		if opts.token = strings.TrimSpace(string(raw)); opts.token == "" {
			return opts, fmt.Errorf("--token-file %s is empty", tokenFile)
		}
	}
	if opts.token == "" {
		opts.token = strings.TrimSpace(os.Getenv("ATE_REMOTE_TOKEN"))
	}
	switch u, err := url.Parse(opts.server); {
	case opts.server == "":
		return opts, errors.New("--server or ATE_REMOTE_SERVER is required")
	case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
		return opts, errors.New("the server must be an http or https URL")
	}
	if opts.session != "" && !execapi.ValidSessionID(opts.session) {
		return opts, fmt.Errorf("invalid --session %q (want at most 64 letters, digits, \".\", \"_\", or \"-\")", opts.session)
	}
	if opts.timeout <= 0 {
		return opts, errors.New("--timeout must be positive")
	}
	if err := (execapi.Meta{Command: opts.command, ExecDir: opts.execDir}).Validate(); err != nil {
		return opts, err
	}
	return opts, nil
}

// runExec returns the exit code for the process. Only output of the remote command goes to
// stdout.
func runExec(args []string, stdout, stderr io.Writer) int {
	opts, err := parseExecOptions(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	c := &execClient{opts: opts, http: newExecHTTPClient(), stdout: stdout, stderr: stderr}
	if err != nil {
		c.printf("%v", err)
		return exitUsage
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	ctx, stop := context.WithTimeoutCause(ctx, opts.timeout, errExecTimeout)
	defer stop()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		select {
		case sig := <-signals:
			// A second signal kills this process at once.
			signal.Reset(syscall.SIGINT, syscall.SIGTERM)
			cancel(signalError{sig.(syscall.Signal)})
		case <-ctx.Done():
		}
	}()

	code, err := c.run(ctx)
	if err == nil {
		return code
	}
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	c.printf("%v", err)
	var sig signalError
	switch {
	case errors.As(err, &sig):
		return 128 + int(sig.sig)
	case errors.Is(err, errExecTimeout):
		return exitTimeout
	default:
		return execapi.ExitInfra
	}
}

func newExecHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The server checks the credentials before it asks for the body.
	transport.ExpectContinueTimeout = 5 * time.Second
	return &http.Client{
		Transport: transport,
		// A redirect would drop the body or send the token to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

type execClient struct {
	opts           execOptions
	http           *http.Client
	stdout, stderr io.Writer
}

func (c *execClient) printf(format string, args ...any) {
	fmt.Fprintf(c.stderr, "ate-ci-runner: "+format+"\n", args...)
}

func (c *execClient) status(format string, args ...any) {
	if !c.opts.quiet {
		c.printf(format, args...)
	}
}

func (c *execClient) run(ctx context.Context) (int, error) {
	dir, err := os.Getwd()
	if err != nil {
		return 0, err
	}
	root, repoErr := gitLine(ctx, dir, "rev-parse", "--show-toplevel")
	inRepo := repoErr == nil
	if inRepo {
		dir = root
	} else if !c.opts.noSync {
		return 0, fmt.Errorf("the current directory is not in a git working tree (--no-sync works without one): %w", repoErr)
	}
	session := c.opts.session
	if session == "" {
		session = sessionSlug(ctx, dir, inRepo)
	}
	meta := execapi.Meta{
		Command:    c.opts.command,
		Env:        c.opts.env,
		ExecDir:    c.opts.execDir,
		ForceFresh: c.opts.refresh,
	}
	var snap snapshot
	if !c.opts.noSync {
		tmpDir, err := os.MkdirTemp("", "ate-exec-")
		if err != nil {
			return 0, err
		}
		defer os.RemoveAll(tmpDir)
		if snap, err = (worktree{root: dir, warn: c.printf}).snapshot(ctx, c.opts.base, tmpDir); err != nil {
			return 0, err
		}
		meta.BaseSHA, meta.DeletedFiles = snap.base, snap.deleted
		if snap.bundlePath != "" {
			meta.HeadSHA = snap.head
		}
	}
	c.status("session %s", session)
	resp, err := c.start(ctx, session, meta, snap)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return c.stream(ctx, resp)
}

// start sends the request until the session accepts it.
func (c *execClient) start(ctx context.Context, session string, meta execapi.Meta, snap snapshot) (*http.Response, error) {
	endpoint := strings.TrimRight(c.opts.server, "/") + "/v1/sessions/" + session + "/exec"
	started, waiting := time.Now(), false
	for {
		resp, err := c.post(ctx, endpoint, meta, snap)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusOK {
			return resp, nil
		}
		msg := errorMessage(resp)
		wait := time.Second
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			if sec, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && sec > 0 {
				wait = min(time.Duration(sec)*time.Second, time.Minute)
			}
			if !waiting {
				c.status("waiting for a free runner: %s", msg)
				waiting = true
			}
		case resp.StatusCode == http.StatusConflict && time.Since(started) < busyRetryTimeout:
		case resp.StatusCode == http.StatusConflict:
			return nil, fmt.Errorf("session %s: %s (set another --session to run commands in parallel)", session, msg)
		case resp.StatusCode == http.StatusUnauthorized:
			return nil, fmt.Errorf("server returned %d: %s (set ATE_REMOTE_TOKEN or --token-file)", resp.StatusCode, msg)
		default:
			return nil, fmt.Errorf("server returned %d: %s", resp.StatusCode, msg)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}

func (c *execClient) post(ctx context.Context, endpoint string, meta execapi.Meta, snap snapshot) (*http.Response, error) {
	body, err := execapi.NewBody(meta, snap.bundlePath, snap.dirtyPath)
	if err != nil {
		return nil, err
	}
	// The transport closes the body.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		_ = body.Close()
		return nil, err
	}
	req.ContentLength = body.Size()
	req.Header.Set("Content-Type", body.ContentType)
	req.Header.Set("Expect", "100-continue")
	req.Header.Set("User-Agent", "ate-ci-runner/"+version)
	if c.opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.opts.token)
	}
	return c.http.Do(req)
}

// errorMessage reads the JSON error of the API, or the text of a proxy in front of it.
func errorMessage(resp *http.Response) string {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	var payload struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &payload) == nil && payload.Error != "" {
		return payload.Error
	}
	if msg := strings.TrimSpace(string(raw)); msg != "" {
		return strconv.Quote(msg[:min(len(msg), 300)])
	}
	return http.StatusText(resp.StatusCode)
}

// stream copies the output to stdout and stderr until the exit frame, and returns its code.
func (c *execClient) stream(ctx context.Context, resp *http.Response) (int, error) {
	var idle atomic.Bool
	watchdog := time.AfterFunc(streamIdleTimeout, func() {
		idle.Store(true)
		_ = resp.Body.Close()
	})
	defer watchdog.Stop()
	dec := json.NewDecoder(resp.Body)
	var lastErrOutput []byte
	for {
		var frame execapi.Frame
		err := dec.Decode(&frame)
		// A slow reader of our output must not look like a dead server.
		watchdog.Stop()
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return 0, ctx.Err()
			case idle.Load():
				return 0, errStreamIdle
			}
			return 0, fmt.Errorf("the connection ended before the command did: %w", err)
		}
		switch frame.Type {
		case execapi.FrameOut:
			_, err = c.stdout.Write(frame.Data)
		case execapi.FrameErr:
			lastErrOutput = frame.Data
			_, err = c.stderr.Write(frame.Data)
		case execapi.FrameStatus:
			c.status("%s", frame.Message)
		case execapi.FrameExit:
			if frame.Code == nil {
				return 0, errors.New("the server sent no exit code")
			}
			// The sandbox agent already writes some errors to stderr.
			if frame.Error != "" && !bytes.Contains(lastErrOutput, []byte(frame.Error)) {
				c.printf("%s", frame.Error)
			}
			c.status("exit code %d after %s", *frame.Code, (time.Duration(frame.DurationMS) * time.Millisecond).Round(100*time.Millisecond))
			return *frame.Code, nil
		}
		if err != nil {
			return 0, fmt.Errorf("write output: %w", err)
		}
		watchdog.Reset(streamIdleTimeout)
	}
}
