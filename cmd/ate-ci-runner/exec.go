package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"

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

	tokenCmdTimeout = 30 * time.Second
	maxTokenFile    = 64 << 10
)

// tokenCmdMinAge limits how often a 401 runs --token-cmd again. A token can expire during the wait
// for a free runner. Tests change it.
var tokenCmdMinAge = time.Minute

var headerNameRe = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")

// reservedHeaders belong to the request itself or to the connection.
var reservedHeaders = []string{
	"Connection", "Content-Length", "Content-Type", "Expect", "Host", "Keep-Alive", "Proxy-Connection",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade", "User-Agent",
}

var (
	errExecTimeout = errors.New("timed out")
	errStreamIdle  = errors.New("the server stopped responding")
)

// signalError is the cancellation cause after SIGINT or SIGTERM.
type signalError struct{ sig syscall.Signal }

func (e signalError) Error() string { return "stopped by " + e.sig.String() }

type execOptions struct {
	server, token, session, base, execDir string
	tokenFile                             string // read before each request; token is then empty
	tokenCmd                              string // used if token and tokenFile are empty
	authHeader                            string
	headers                               map[string]string
	noSync, refresh, quiet                bool
	timeout                               time.Duration
	env                                   map[string]string
	command                               []string
}

// parseHeaders checks the --header flags. Its errors do not show values, which can be secret.
func parseHeaders(pairs []string, authHeader string) (map[string]string, error) {
	headers := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		name, value, ok := strings.Cut(pair, "=")
		if !ok || !headerNameRe.MatchString(name) {
			return nil, errors.New("invalid --header (want KEY=VALUE)")
		}
		name = http.CanonicalHeaderKey(name)
		switch {
		case slices.Contains(reservedHeaders, name):
			return nil, fmt.Errorf("--header cannot set %s", name)
		case name == http.CanonicalHeaderKey(authHeader):
			return nil, fmt.Errorf("--header cannot set %s, which holds the bearer token (see --auth-header)", name)
		case strings.ContainsFunc(value, unicode.IsControl):
			return nil, fmt.Errorf("the value of --header %s has control characters", name)
		}
		headers[name] = value
	}
	return headers, nil
}

// isToken reports whether s can be one bearer token.
func isToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

// readTokenFile returns the token in a file and whether the opened descriptor is a regular file.
// Its errors never show the content.
func readTokenFile(path string) (string, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", false, fmt.Errorf("read the token file: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", false, fmt.Errorf("stat the token file: %w", err)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxTokenFile+1))
	if err != nil {
		return "", false, fmt.Errorf("read the token file: %w", err)
	}
	if len(raw) > maxTokenFile {
		return "", false, fmt.Errorf("the token file %s is larger than %d bytes", path, maxTokenFile)
	}
	token := strings.TrimSpace(string(raw))
	switch {
	case token == "":
		return "", false, fmt.Errorf("the token file %s is empty", path)
	case !isToken(token):
		return "", false, fmt.Errorf("the token file %s must hold one token and nothing else", path)
	}
	return token, info.Mode().IsRegular(), nil
}

func parseExecOptions(args []string, stderr io.Writer) (execOptions, error) {
	var opts execOptions
	var envPairs, headerPairs envSliceFlag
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
	fs.StringVar(&opts.tokenFile, "token-file", "", "File that holds the bearer token, read again before each retry so that a rotated token is used (default from ATE_REMOTE_TOKEN_FILE, if ATE_REMOTE_TOKEN is empty)")
	fs.StringVar(&opts.tokenCmd, "token-cmd", "", "Shell command that prints the bearer token (default from ATE_REMOTE_TOKEN_CMD, if there is no other token)")
	fs.StringVar(&opts.authHeader, "auth-header", cmp.Or(os.Getenv("ATE_REMOTE_AUTH_HEADER"), "Authorization"), "Header for the bearer token (default from ATE_REMOTE_AUTH_HEADER)")
	fs.Var(&headerPairs, "header", "KEY=VALUE request header for a proxy in front of the server (repeatable; other local users can see it)")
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
	if !headerNameRe.MatchString(opts.authHeader) || slices.Contains(reservedHeaders, http.CanonicalHeaderKey(opts.authHeader)) {
		return opts, fmt.Errorf("invalid --auth-header %q", opts.authHeader)
	}
	if opts.headers, err = parseHeaders(headerPairs, opts.authHeader); err != nil {
		return opts, err
	}
	sources := 0
	for _, source := range []string{opts.token, opts.tokenFile, opts.tokenCmd} {
		if source != "" {
			sources++
		}
	}
	if sources > 1 {
		return opts, errors.New("set only one of --token, --token-file, and --token-cmd")
	}
	if sources == 0 {
		if opts.token = strings.TrimSpace(os.Getenv("ATE_REMOTE_TOKEN")); opts.token == "" {
			if opts.tokenFile = os.Getenv("ATE_REMOTE_TOKEN_FILE"); opts.tokenFile == "" {
				opts.tokenCmd = os.Getenv("ATE_REMOTE_TOKEN_CMD")
			}
		}
	}
	if opts.tokenFile != "" {
		token, regular, err := readTokenFile(opts.tokenFile)
		if err != nil {
			return opts, err
		}
		// A pipe, such as the <(command) of a shell, has its content only once.
		if !regular {
			opts.token, opts.tokenFile = token, ""
		}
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

// runTokenCmd returns the token that --token-cmd prints. Errors never show its output.
func (c *execClient) runTokenCmd(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, tokenCmdTimeout, fmt.Errorf("no result after %s", tokenCmdTimeout))
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", c.opts.tokenCmd)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.Stderr = c.stderr
	cmd.WaitDelay = time.Second // for children that keep stdout open
	out, err := cmd.Output()
	if ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	if err != nil {
		return "", fmt.Errorf("--token-cmd failed: %w", err)
	}
	token := strings.TrimSpace(string(out))
	if !isToken(token) {
		return "", errors.New("--token-cmd must print one token and nothing else")
	}
	return token, nil
}

// tokenFileChanged reports whether the token file holds another valid token than the one just sent.
func (c *execClient) tokenFileChanged(sent string) bool {
	if c.opts.tokenFile == "" {
		return false
	}
	token, _, err := readTokenFile(c.opts.tokenFile)
	return err == nil && token != sent
}

// start sends the request until the session accepts it.
func (c *execClient) start(ctx context.Context, session string, meta execapi.Meta, snap snapshot) (*http.Response, error) {
	endpoint := strings.TrimRight(c.opts.server, "/") + "/v1/sessions/" + session + "/exec"
	token := c.opts.token
	var tokenTime time.Time
	started, waiting, waited := time.Now(), false, false
	rotated := false // the last request was a retry with a rotated token
	for {
		if c.opts.tokenFile != "" {
			var err error
			if token, _, err = readTokenFile(c.opts.tokenFile); err != nil {
				return nil, err
			}
		} else if token == "" && c.opts.tokenCmd != "" {
			var err error
			if token, err = c.runTokenCmd(ctx); err != nil {
				return nil, err
			}
			tokenTime = time.Now()
		}
		resp, err := c.post(ctx, endpoint, token, meta, snap)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusOK {
			return resp, nil
		}
		msg := redactSecret(errorMessage(resp), token)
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
			waited, rotated = true, false
		case resp.StatusCode == http.StatusConflict && time.Since(started) < busyRetryTimeout:
			waited, rotated = true, false
		case resp.StatusCode == http.StatusConflict:
			return nil, fmt.Errorf("session %s: %s (set another --session to run commands in parallel)", session, msg)
		case resp.StatusCode == http.StatusUnauthorized && c.opts.tokenCmd != "" && (time.Since(tokenTime) >= tokenCmdMinAge || waited):
			token, wait, waited = "", 0, false
		case resp.StatusCode == http.StatusUnauthorized && !rotated && c.tokenFileChanged(token):
			wait, rotated = 0, true
		case resp.StatusCode == http.StatusUnauthorized:
			return nil, fmt.Errorf("server returned %d: %s (set ATE_REMOTE_TOKEN, --token-file, or --token-cmd)", resp.StatusCode, msg)
		case resp.StatusCode == http.StatusForbidden:
			return nil, fmt.Errorf("access denied: server returned %d: %s", resp.StatusCode, msg)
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

func (c *execClient) post(ctx context.Context, endpoint, token string, meta execapi.Meta, snap snapshot) (*http.Response, error) {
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
	for name, value := range c.opts.headers {
		req.Header.Set(name, value)
	}
	if token != "" {
		req.Header.Set(c.opts.authHeader, "Bearer "+token)
	}
	return c.http.Do(req)
}

// redactSecret masks any occurrence of secret that a server or proxy reflected in an error body.
func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[redacted]")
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
