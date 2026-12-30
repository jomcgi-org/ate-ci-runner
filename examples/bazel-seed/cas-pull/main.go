// Command cas-pull copies the outputs of a remote Bazel build to this machine, directly from the
// content-addressable storage (CAS) of the remote cache.
//
// It reads the file of --build_event_json_file. With --remote_download_outputs=minimal, the outputs never
// pass through the sandbox. Outputs that are not in the CAS come from `ate-ci-runner pull`.
package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

// The exit codes of `ate-ci-runner pull`.
const (
	exitUsage   = 2
	exitTimeout = 124
	exitFailure = 125
)

var errTimeout = errors.New("timed out")

// stringList is a repeatable flag. It never fails, because the flag package shows the value in the error.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, ",") }
func (l *stringList) Set(s string) error { *l = append(*l, s); return nil }

type options struct {
	bep         string
	outDir      string
	selection   selection
	concurrency int
	timeout     time.Duration
	quiet       bool
	executable  bool
	cas         *casClient

	noFallback bool
	ateBin     string
	session    string
	server     string
	tokenFile  string
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	opts := options{cas: &casClient{}}
	var targets, groups, headers stringList
	var cas, instance, caCert string
	fs := flag.NewFlagSet("cas-pull", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: cas-pull --bep <file> [flags]\n\n"+
			"Copies the outputs of a remote Bazel build from the remote cache to this machine.\n"+
			"The exit code is 0, 2 for invalid flags, 124 after --timeout, or 125 after another error.\n\n")
		fs.PrintDefaults()
	}
	fs.StringVar(&opts.bep, "bep", "", "Build event file that Bazel wrote with --build_event_json_file (required)")
	fs.StringVar(&opts.outDir, "out-dir", ".", "Local directory for bazel-bin/... and bazel-testlogs/...")
	fs.Var(&targets, "target", "Pull only the outputs of this target `label` (repeatable; default: all targets in the file)")
	fs.Var(&groups, "output-group", "Also pull this output group (repeatable)")
	fs.BoolVar(&opts.selection.noTests, "no-tests", false, "Do not pull test logs and other test outputs")

	fs.StringVar(&cas, "cas", os.Getenv("BAZEL_CAS_ENDPOINT"), "CAS `endpoint`: grpc://host:port, grpcs://host:port, or host:port with TLS (default from BAZEL_CAS_ENDPOINT, or else the host of each bytestream URI)")
	fs.StringVar(&instance, "instance", "", "REAPI instance `name` (default: the one of each bytestream URI)")
	fs.StringVar(&caCert, "ca-cert", "", "PEM `file` with the only CAs to trust for TLS")
	fs.Var(&headers, "header", "`KEY=VALUE` request header for the CAS (repeatable, needs --cas; other local users can see it)")
	fs.BoolVar(&opts.cas.zstd, "zstd", false, "Download compressed blobs (the CAS must support compressed-blobs/zstd)")
	fs.IntVar(&opts.concurrency, "concurrency", 4, "Number of parallel downloads from the CAS")

	fs.DurationVar(&opts.timeout, "timeout", 15*time.Minute, "Time limit for the whole run")
	fs.BoolVar(&opts.quiet, "quiet", false, "Print only warnings and errors")
	fs.BoolVar(&opts.executable, "executable", false, "Make every pulled file executable (default: only ELF, Mach-O and #! files)")

	fs.BoolVar(&opts.noFallback, "no-fallback", false, "Fail if an output is not in the CAS, instead of running `ate-ci-runner pull`")
	fs.StringVar(&opts.ateBin, "ate-bin", "ate-ci-runner", "The ate-ci-runner `executable` for outputs that are not in the CAS")
	fs.StringVar(&opts.selection.remoteWorkspace, "remote-workspace", "/ws/", "Workspace `directory` in the sandbox")
	fs.StringVar(&opts.session, "session", "", "--session for ate-ci-runner pull")
	fs.StringVar(&opts.server, "server", "", "--server for ate-ci-runner pull (default from ATE_REMOTE_SERVER)")
	fs.StringVar(&opts.tokenFile, "token-file", "", "--token-file for ate-ci-runner pull (default from the ATE_REMOTE_TOKEN variables)")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	opts.selection.targets, opts.selection.groups = targets, groups

	switch {
	case fs.NArg() > 0:
		// Do not show the argument: it can be the second half of an unquoted --header.
		return opts, errors.New("unexpected arguments after the flags")
	case opts.bep == "":
		return opts, errors.New("--bep is required")
	case opts.outDir == "":
		return opts, errors.New("--out-dir is empty")
	case opts.concurrency < 1:
		return opts, errors.New("--concurrency must be at least 1")
	case opts.timeout <= 0:
		return opts, errors.New("--timeout must be positive")
	case !path.IsAbs(opts.selection.remoteWorkspace):
		return opts, errors.New("--remote-workspace must be an absolute path")
	case opts.session != "" && !execapi.ValidSessionID(opts.session):
		return opts, fmt.Errorf("invalid --session %q", opts.session)
	}
	opts.selection.remoteWorkspace = path.Clean(opts.selection.remoteWorkspace)
	for _, target := range targets {
		if _, err := parseLabel(target); err != nil {
			return opts, fmt.Errorf("--target: %w", err)
		}
	}
	var err error
	if opts.cas.headers, err = parseHeaders(headers); err != nil {
		return opts, err
	}
	if cas != "" {
		e, err := parseEndpoint(cas)
		if err != nil {
			return opts, err
		}
		if caCert != "" && !e.tls {
			return opts, errors.New("--ca-cert needs a grpcs:// endpoint")
		}
		opts.cas.endpoint = &e
	} else if len(headers) > 0 {
		// The sandbox writes the URIs, so it could send the credentials to any host.
		return opts, errors.New("--header needs --cas or BAZEL_CAS_ENDPOINT")
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "instance" {
			opts.cas.instance = &instance
		}
	})
	opts.cas.tls, err = newTLSConfig(caCert)
	return opts, err
}

// logger writes messages to stderr.
type logger struct {
	quiet  bool
	redact *strings.Replacer // removes the values of --header

	mu sync.Mutex
	w  io.Writer
}

func newLogger(w io.Writer, quiet bool, headers map[string][]string) *logger {
	var pairs []string
	for _, values := range headers {
		for _, value := range values {
			pairs = append(pairs, value, "[redacted]")
		}
	}
	// A server can also show only the credential of "Bearer <token>".
	for _, values := range headers {
		for _, value := range values {
			if _, token, ok := strings.Cut(value, " "); ok && token != "" {
				pairs = append(pairs, token, "[redacted]")
			}
		}
	}
	return &logger{w: w, quiet: quiet, redact: strings.NewReplacer(pairs...)}
}

func (l *logger) print(text string) {
	// The BEP file and the servers control parts of the text, and control characters can change the terminal.
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return '?'
		}
		return r
	}, text)
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.w, "cas-pull: %s\n", text)
}

// errorf prints an error or a warning, also with --quiet.
func (l *logger) errorf(format string, args ...any) {
	l.print(l.redact.Replace(fmt.Sprintf(format, args...)))
}

func (l *logger) statusf(format string, args ...any) {
	if !l.quiet {
		l.print(fmt.Sprintf(format, args...))
	}
}

// logLines writes child process output line by line through the same redaction and control-character filter.
func (l *logger) logLines(raw []byte) {
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		l.print(l.redact.Replace(line))
	}
}

type puller struct {
	options
	log  *logger
	tree *localTree

	pulled, unchanged atomic.Int64
}

func (p *puller) run(ctx context.Context) error {
	artifacts, err := p.readBEP()
	if err != nil {
		return err
	}
	var blobs, files []artifact
	for _, a := range artifacts {
		if a.blob != nil {
			blobs = append(blobs, a)
		} else {
			files = append(files, a)
		}
	}
	if p.noFallback && len(files) > 0 {
		return fmt.Errorf("%d outputs exist only in the sandbox, for example %s, and --no-fallback is set", len(files), files[0].name)
	}
	if p.tree, err = openTree(p.outDir, p.executable); err != nil {
		return err
	}
	defer p.tree.close()
	defer p.cas.close()

	missing, err := p.pullBlobs(ctx, blobs)
	if err != nil {
		return err
	}
	// One at a time, because the server refuses parallel requests for one session.
	for _, a := range append(files, missing...) {
		if err := p.pullFile(ctx, a); err != nil {
			return err
		}
	}
	p.log.statusf("%d files pulled, %d unchanged, %d bytes from the CAS", p.pulled.Load(), p.unchanged.Load(), p.cas.received.Load())
	return nil
}

func (p *puller) readBEP() ([]artifact, error) {
	f, err := os.Open(p.bep)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := parseBEP(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p.bep, err)
	}
	artifacts, warnings, err := b.artifacts(p.selection)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p.bep, err)
	}
	if !b.finished {
		p.log.errorf("warning: %s has no last event, so it can miss outputs", p.bep)
	}
	for _, warning := range warnings {
		p.log.errorf("warning: %s", warning)
	}
	return artifacts, nil
}

// pullBlobs downloads the blobs in parallel and stops at the first error. It returns the ones that the CAS
// does not have.
func (p *puller) pullBlobs(ctx context.Context, blobs []artifact) ([]artifact, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	notFound := make([]bool, len(blobs))
	var wg sync.WaitGroup
	for range min(p.concurrency, len(blobs)) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(blobs) {
					return
				}
				err := p.pullBlob(ctx, blobs[i])
				if isNotFound(err) && !p.noFallback {
					notFound[i] = true
				} else if err != nil {
					cancel(err) // only the first call has an effect
				}
			}
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	var missing []artifact
	for i, a := range blobs {
		if notFound[i] {
			missing = append(missing, a)
		}
	}
	return missing, nil
}

func (p *puller) pullBlob(ctx context.Context, a artifact) error {
	if skip, err := p.skip(a); skip || err != nil {
		return err
	}
	err := p.cas.read(ctx, *a.blob, func(content io.Reader) error {
		return p.tree.write(a.name, content, a.blob.digest)
	})
	if err != nil {
		return err
	}
	p.pulled.Add(1)
	p.log.statusf("pulled %s (%d bytes)", a.name, a.blob.size)
	return nil
}

// skip reports whether the local file stays as it is.
func (p *puller) skip(a artifact) (bool, error) {
	exists, err := p.tree.exists(a.name)
	if !exists || err != nil {
		return false, err
	}
	if a.digest != nil && p.tree.matches(a.name, *a.digest) {
		p.unchanged.Add(1)
		p.log.statusf("unchanged %s", a.name)
		if isGenerated(a.name) || p.executable {
			return true, p.tree.ensureExecutable(a.name)
		}
		return true, nil
	}
	if !isGenerated(a.name) {
		// The output is a source file, and the user can have edited it since the build.
		p.log.errorf("warning: kept the local source file %s, which can differ from the one in the build", a.name)
		return true, nil
	}
	return false, nil
}

// pullFile copies an output that is not in the CAS out of the sandbox. It pulls into a private
// staging directory next to the target, verifies that one regular file with the expected digest was
// written, and renames it atomically so a failure never removes an earlier valid file.
func (p *puller) pullFile(ctx context.Context, a artifact) error {
	if skip, err := p.skip(a); skip || err != nil {
		return err
	}
	if err := p.tree.ensureParents(a.name, true); err != nil {
		return err
	}
	if a.blob != nil {
		p.log.statusf("%s is not in the CAS", a.name)
	}
	stageRel, err := p.tree.createStageDir(path.Dir(a.name))
	if err != nil {
		return err
	}
	stageAbs := filepath.Join(p.outDir, filepath.FromSlash(stageRel))
	defer os.RemoveAll(stageAbs)

	stageFileRel := path.Join(stageRel, "file")
	stageFileAbs := filepath.Join(stageAbs, "file")

	args := []string{"pull"}
	if p.session != "" {
		args = append(args, "--session="+p.session)
	}
	if p.server != "" {
		args = append(args, "--server="+p.server)
	}
	if p.tokenFile != "" {
		args = append(args, "--token-file="+p.tokenFile)
	}
	if p.quiet {
		args = append(args, "--quiet")
	}
	// Without "--", a path in the BEP file could be a flag, such as --token-cmd.
	args = append(args, "--", a.remote, stageFileAbs)
	var childOut bytes.Buffer
	cmd := exec.CommandContext(ctx, p.ateBin, args...)
	cmd.Stdout, cmd.Stderr = &childOut, &childOut
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	runErr := cmd.Run()
	if childOut.Len() > 0 {
		p.log.logLines(childOut.Bytes())
	}
	if runErr != nil {
		return fmt.Errorf("%s pull %s: %w", p.ateBin, a.remote, runErr)
	}

	entries, err := os.ReadDir(stageAbs)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return fmt.Errorf("%s pull did not write %s", p.ateBin, a.name)
	}
	if len(entries) != 1 || entries[0].Name() != "file" {
		return fmt.Errorf("%s pull %s did not write a single file", p.ateBin, a.remote)
	}
	info, err := p.tree.root.Lstat(stageFileRel)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s pull %s wrote a non-regular file", p.ateBin, a.remote)
	}
	if a.digest != nil && !p.tree.matches(stageFileRel, *a.digest) {
		return fmt.Errorf("%s: the file in the sandbox does not match the digest in the BEP file (did another build run since?)", a.name)
	}
	if p.executable {
		if err := p.tree.ensureExecutable(stageFileRel); err != nil {
			return err
		}
	}
	if err := p.tree.root.Rename(stageFileRel, a.name); err != nil {
		return err
	}
	p.pulled.Add(1)
	return nil // pull keeps the permissions
}

// run returns the exit code for the process.
func run(ctx context.Context, args []string, stderr io.Writer) int {
	opts, err := parseOptions(args, stderr)
	log := newLogger(stderr, opts.quiet, opts.cas.headers)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		log.errorf("%v", err)
		return exitUsage
	}
	ctx, cancel := context.WithTimeoutCause(ctx, opts.timeout, fmt.Errorf("%w after %s", errTimeout, opts.timeout))
	defer cancel()
	p := &puller{options: opts, log: log}
	if err := p.run(ctx); err != nil {
		err = cmp.Or(context.Cause(ctx), err)
		log.errorf("%v", err)
		if errors.Is(err, errTimeout) {
			return exitTimeout
		}
		return exitFailure
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal ends the process at once
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}
