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
	"os"
	"sync/atomic"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

type execOptions struct {
	remoteOptions
	base, execDir   string
	noSync, refresh bool
	env             map[string]string
	outputs         []output
	command         []string
}

func parseExecOptions(args []string, stderr io.Writer) (execOptions, error) {
	var opts execOptions
	var envPairs, outputs envSliceFlag
	fs := flag.NewFlagSet("exec", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: ate-ci-runner exec [flags] -- <command> [args...]\n\n"+
			"Runs a command on a warm remote session that has the commits and changes of the local git working tree.\n"+
			"The exit code is the one of the command, 125 if it could not run, or 124 after --timeout.\n\n")
		fs.PrintDefaults()
	}
	opts.addFlags(fs, "Time limit for the whole exec, including the wait for a free runner and --output", "Print only the output of the command, and errors")
	fs.StringVar(&opts.base, "base", "origin/main", "Ref whose merge base with HEAD the remote workspace starts from")
	fs.BoolVar(&opts.noSync, "no-sync", false, "Run in the remote workspace as it is, and send no local state")
	fs.BoolVar(&opts.refresh, "refresh", false, "Replace the runner of the session with a new fork of the newest snapshot")
	fs.StringVar(&opts.execDir, "exec-dir", "", "Working directory of the command, relative to the repository root (default: the root)")
	fs.Var(&envPairs, "env", "KEY=VALUE env var for the command (repeatable)")
	fs.Var(&outputs, "output", "REMOTE[:LOCAL] file, directory, or glob in the remote workspace to copy to this machine after the command, also if the command fails (repeatable; default LOCAL: the same path in the local repository)")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	opts.command = fs.Args()
	var err error
	if opts.env, err = parseEnvPairs(envPairs); err != nil {
		return opts, err
	}
	if opts.outputs, err = parseOutputs(outputs); err != nil {
		return opts, err
	}
	if err := opts.finish(); err != nil {
		return opts, err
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
	c := &execClient{remoteClient: newRemoteClient(opts.remoteOptions, stderr), opts: opts, stdout: stdout}
	if err != nil {
		c.printf("%v", err)
		return exitUsage
	}

	return c.runWithSignals(c.run)
}

type execClient struct {
	remoteClient
	opts   execOptions
	stdout io.Writer
	execID string // from the exit frame; empty with an older server
}

func (c *execClient) run(ctx context.Context) (int, error) {
	local, err := c.locate(ctx)
	if err != nil {
		return 0, err
	}
	if local.repoErr != nil && !c.opts.noSync {
		return 0, fmt.Errorf("the current directory is not in a git working tree (--no-sync works without one): %w", local.repoErr)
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
		if snap, err = (worktree{root: local.dir, warn: c.printf}).snapshot(ctx, c.opts.base, tmpDir); err != nil {
			return 0, err
		}
		meta.BaseSHA, meta.DeletedFiles = snap.base, snap.deleted
		if snap.bundlePath != "" {
			meta.HeadSHA = snap.head
		}
	}
	c.status("session %s", local.session)
	resp, err := c.send(ctx, local.session, "/exec", "(set another --session to run commands in parallel)", func(url string) (*http.Request, error) {
		return newExecRequest(url, meta, snap)
	})
	if err != nil {
		return 0, err
	}
	code, ran, err := func() (int, bool, error) {
		defer resp.Body.Close()
		return c.stream(ctx, resp)
	}()
	if err != nil || !ran || len(c.opts.outputs) == 0 {
		return code, err
	}
	local.execID = c.execID
	return c.pullOutputs(ctx, local, code)
}

// pullOutputs copies the --output files. The exit code of a failed command matters more than a file
// that the command then did not write.
func (c *execClient) pullOutputs(ctx context.Context, local checkout, code int) (int, error) {
	failed := false
	for _, out := range c.opts.outputs {
		err := c.pull(ctx, local, out)
		if err == nil {
			continue
		}
		failed = true
		if ctx.Err() != nil {
			if code == 0 {
				return 0, ctx.Err()
			}
			c.printf("--output %s: %v", out.remote, context.Cause(ctx))
			break
		}
		c.printf("--output %s: %v", out.remote, err)
	}
	if code == 0 && failed {
		return execapi.ExitInfra, nil
	}
	return code, nil
}

func newExecRequest(url string, meta execapi.Meta, snap snapshot) (*http.Request, error) {
	body, err := execapi.NewBody(meta, snap.bundlePath, snap.dirtyPath)
	if err != nil {
		return nil, err
	}
	// The transport closes the body.
	req, err := http.NewRequest(http.MethodPost, url, body)
	if err != nil {
		_ = body.Close()
		return nil, err
	}
	req.ContentLength = body.Size()
	req.Header.Set("Content-Type", body.ContentType)
	req.Header.Set("Expect", "100-continue")
	return req, nil
}

// stream copies the output to stdout and stderr until the exit frame. It returns the exit code and whether the
// command ran.
func (c *execClient) stream(ctx context.Context, resp *http.Response) (code int, ran bool, err error) {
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
				return 0, false, ctx.Err()
			case idle.Load():
				return 0, false, errStreamIdle
			}
			return 0, false, fmt.Errorf("the connection ended before the command did: %w", err)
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
				return 0, false, errors.New("the server sent no exit code")
			}
			c.execID = frame.ExecID
			// The sandbox agent already writes some errors to stderr.
			if frame.Error != "" && !bytes.Contains(lastErrOutput, []byte(frame.Error)) {
				c.printf("%s", frame.Error)
			}
			c.status("exit code %d after %s", *frame.Code, (time.Duration(frame.DurationMS) * time.Millisecond).Round(100*time.Millisecond))
			// Without a command that ran, there are no new files.
			infra := *frame.Code == execapi.ExitInfra || *frame.Code == execapi.ExitNotFound
			return *frame.Code, frame.Error == "" || !infra, nil
		}
		if err != nil {
			return 0, false, fmt.Errorf("write output: %w", err)
		}
		watchdog.Reset(streamIdleTimeout)
	}
}
