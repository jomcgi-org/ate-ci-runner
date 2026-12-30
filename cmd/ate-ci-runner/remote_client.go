package main

import (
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
	"syscall"
	"time"
	"unicode"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// Exit codes of `ate-ci-runner exec` and `ate-ci-runner pull` that do not come from the remote command.
const (
	exitUsage   = 2
	exitTimeout = 124
)

const (
	// streamIdleTimeout ends a dead connection. The server sends a ping at least every
	// 20 seconds.
	streamIdleTimeout = 2 * time.Minute
	// busyRetryTimeout covers a previous command of the session that is still being cancelled.
	busyRetryTimeout = 15 * time.Second
	maxErrorBody     = 64 << 10
	maxProxyError    = 300 // of an error body that is not from the API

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

// remoteOptions are the flags that all clients of the remote session API share.
type remoteOptions struct {
	server, token, session string
	tokenFile              string // read before each request; token is then empty
	tokenCmd               string // used if token and tokenFile are empty
	authHeader             string
	headerPairs            envSliceFlag
	headers                map[string]string
	quiet                  bool
	timeout                time.Duration
}

func (o *remoteOptions) addFlags(fs *flag.FlagSet, timeoutUsage, quietUsage string) {
	fs.StringVar(&o.server, "server", os.Getenv("ATE_REMOTE_SERVER"), "Base URL of the remote session API (default from ATE_REMOTE_SERVER)")
	// Not a flag default, because PrintDefaults would show the secret.
	fs.StringVar(&o.token, "token", "", "Bearer token (default from ATE_REMOTE_TOKEN; other local users can see a flag, so prefer that or --token-file)")
	fs.StringVar(&o.tokenFile, "token-file", "", "File that holds the bearer token, read again before each retry so that a rotated token is used (default from ATE_REMOTE_TOKEN_FILE, if ATE_REMOTE_TOKEN is empty)")
	fs.StringVar(&o.tokenCmd, "token-cmd", "", "Shell command that prints the bearer token (default from ATE_REMOTE_TOKEN_CMD, if there is no other token)")
	fs.StringVar(&o.authHeader, "auth-header", cmp.Or(os.Getenv("ATE_REMOTE_AUTH_HEADER"), "Authorization"), "Header for the bearer token (default from ATE_REMOTE_AUTH_HEADER)")
	fs.Var(&o.headerPairs, "header", "KEY=VALUE request header for a proxy in front of the server (repeatable; other local users can see it)")
	fs.StringVar(&o.session, "session", "", "Session ID (default: derived from the host, user, remote URL, worktree path, and branch)")
	fs.DurationVar(&o.timeout, "timeout", 30*time.Minute, timeoutUsage)
	fs.BoolVar(&o.quiet, "quiet", false, quietUsage)
}

// finish checks the parsed flags and reads the defaults that addFlags cannot show.
func (o *remoteOptions) finish() error {
	var err error
	if !headerNameRe.MatchString(o.authHeader) || slices.Contains(reservedHeaders, http.CanonicalHeaderKey(o.authHeader)) {
		return fmt.Errorf("invalid --auth-header %q", o.authHeader)
	}
	if o.headers, err = parseHeaders(o.headerPairs, o.authHeader); err != nil {
		return err
	}
	sources := 0
	for _, source := range []string{o.token, o.tokenFile, o.tokenCmd} {
		if source != "" {
			sources++
		}
	}
	if sources > 1 {
		return errors.New("set only one of --token, --token-file, and --token-cmd")
	}
	if sources == 0 {
		if o.token = strings.TrimSpace(os.Getenv("ATE_REMOTE_TOKEN")); o.token == "" {
			if o.tokenFile = os.Getenv("ATE_REMOTE_TOKEN_FILE"); o.tokenFile == "" {
				o.tokenCmd = os.Getenv("ATE_REMOTE_TOKEN_CMD")
			}
		}
	}
	if o.tokenFile != "" {
		token, regular, err := readTokenFile(o.tokenFile)
		if err != nil {
			return err
		}
		// A pipe, such as the <(command) of a shell, has its content only once.
		if !regular {
			o.token, o.tokenFile = token, ""
		}
	}
	switch u, err := url.Parse(o.server); {
	case o.server == "":
		return errors.New("--server or ATE_REMOTE_SERVER is required")
	case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
		return errors.New("the server must be an http or https URL")
	}
	if o.session != "" && !execapi.ValidSessionID(o.session) {
		return fmt.Errorf("invalid --session %q (want at most 64 letters, digits, \".\", \"_\", or \"-\")", o.session)
	}
	if o.timeout <= 0 {
		return errors.New("--timeout must be positive")
	}
	return nil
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

// remoteClient sends requests to the remote session API.
type remoteClient struct {
	remote remoteOptions
	http   *http.Client
	stderr io.Writer

	// The token of the last request, and when --token-cmd printed it.
	token     string
	tokenTime time.Time
}

func newRemoteClient(opts remoteOptions, stderr io.Writer) remoteClient {
	return remoteClient{remote: opts, http: newRemoteHTTPClient(), stderr: stderr, token: opts.token}
}

func newRemoteHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The server checks the credentials before it asks for the body.
	transport.ExpectContinueTimeout = 5 * time.Second
	return &http.Client{
		Transport: transport,
		// A redirect would drop the body or send the token to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (c *remoteClient) printf(format string, args ...any) {
	fmt.Fprintf(c.stderr, "ate-ci-runner: "+format+"\n", args...)
}

func (c *remoteClient) status(format string, args ...any) {
	if !c.remote.quiet {
		c.printf(format, args...)
	}
}

// runWithSignals calls run with a context that ends after --timeout, SIGINT, or SIGTERM, and returns the
// exit code for the process.
func (c *remoteClient) runWithSignals(run func(ctx context.Context) (int, error)) int {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	ctx, stop := context.WithTimeoutCause(ctx, c.remote.timeout, errExecTimeout)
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

	code, err := run(ctx)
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

// checkout is the local directory that a command belongs to.
type checkout struct {
	dir     string // the root of the git working tree, or the current directory outside of one
	repoErr error  // why dir is not a git working tree, or nil
	session string
	execID  string // if set, a pull fails after any other command in the session
}

func (c *remoteClient) locate(ctx context.Context) (checkout, error) {
	dir, err := os.Getwd()
	if err != nil {
		return checkout{}, err
	}
	root, repoErr := gitLine(ctx, dir, "rev-parse", "--show-toplevel")
	if repoErr == nil {
		dir = root
	}
	session := c.remote.session
	if session == "" {
		session = sessionSlug(ctx, dir, repoErr == nil)
	}
	return checkout{dir: dir, repoErr: repoErr, session: session}, nil
}

// runTokenCmd returns the token that --token-cmd prints. Errors never show its output.
func (c *remoteClient) runTokenCmd(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, tokenCmdTimeout, fmt.Errorf("no result after %s", tokenCmdTimeout))
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", c.remote.tokenCmd)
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
func (c *remoteClient) tokenFileChanged(sent string) bool {
	if c.remote.tokenFile == "" {
		return false
	}
	token, _, err := readTokenFile(c.remote.tokenFile)
	return err == nil && token != sent
}

// serverError is a refusal that a retry does not change.
type serverError struct {
	status    int
	directory bool // the requested file is a directory
	msg       string
}

func (e *serverError) Error() string { return e.msg }

// send sends a request to an endpoint of the session until the server accepts it. newRequest returns
// the request for each try, without credentials. busyHint is advice for a session that stays busy.
func (c *remoteClient) send(ctx context.Context, session, endpoint, busyHint string, newRequest func(url string) (*http.Request, error)) (*http.Response, error) {
	target := strings.TrimRight(c.remote.server, "/") + "/v1/sessions/" + session + endpoint
	started, waiting, waited := time.Now(), false, false
	rotated := false // the last request was a retry with a rotated token
	for {
		if c.remote.tokenFile != "" {
			var err error
			if c.token, _, err = readTokenFile(c.remote.tokenFile); err != nil {
				return nil, err
			}
		} else if c.token == "" && c.remote.tokenCmd != "" {
			var err error
			if c.token, err = c.runTokenCmd(ctx); err != nil {
				return nil, err
			}
			c.tokenTime = time.Now()
		}
		req, err := newRequest(target)
		if err != nil {
			return nil, err
		}
		req = req.WithContext(ctx)
		req.Header.Set("User-Agent", "ate-ci-runner/"+version)
		for name, value := range c.remote.headers {
			req.Header.Set(name, value)
		}
		if c.token != "" {
			req.Header.Set(c.remote.authHeader, "Bearer "+c.token)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusOK {
			return resp, nil
		}
		msg := errorMessage(resp, c.token)
		refused := func(format string, args ...any) error {
			return &serverError{status: resp.StatusCode, directory: resp.Header.Get(execapi.HeaderFileType) == execapi.FileTypeDirectory, msg: fmt.Sprintf(format, args...)}
		}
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
		case resp.StatusCode == http.StatusConflict && resp.Header.Get(execapi.HeaderStaleExec) != "":
			return nil, refused("session %s: %s", session, msg)
		case resp.StatusCode == http.StatusConflict && time.Since(started) < busyRetryTimeout:
			waited, rotated = true, false
		case resp.StatusCode == http.StatusConflict:
			return nil, refused("session %s: %s %s", session, msg, busyHint)
		case resp.StatusCode == http.StatusUnauthorized && c.remote.tokenCmd != "" && (time.Since(c.tokenTime) >= tokenCmdMinAge || waited):
			c.token, wait, waited = "", 0, false
		case resp.StatusCode == http.StatusUnauthorized && !rotated && c.tokenFileChanged(c.token):
			wait, rotated = 0, true
		case resp.StatusCode == http.StatusUnauthorized:
			return nil, refused("server returned %d: %s (set ATE_REMOTE_TOKEN, --token-file, or --token-cmd)", resp.StatusCode, msg)
		case resp.StatusCode == http.StatusForbidden:
			return nil, refused("access denied: server returned %d: %s", resp.StatusCode, msg)
		default:
			return nil, refused("server returned %d: %s", resp.StatusCode, msg)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}

// redactSecret masks any occurrence of secret that a server or proxy reflected in an error body.
func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[redacted]")
}

// errorMessage reads the JSON error of the API, or the text of a proxy in front of it. It masks secret before
// it shortens or quotes the text, because a part of the secret would not be found any more.
func errorMessage(resp *http.Response, secret string) string {
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	var payload struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &payload) == nil && payload.Error != "" {
		return redactSecret(payload.Error, secret)
	}
	text := redactSecret(string(raw), secret)
	if len(raw) == maxErrorBody {
		text = text[:max(0, len(text)-len(secret))] // can end with a part of the secret
	}
	if text = strings.TrimSpace(text); text != "" {
		return strconv.Quote(text[:min(len(text), maxProxyError)])
	}
	return http.StatusText(resp.StatusCode)
}
