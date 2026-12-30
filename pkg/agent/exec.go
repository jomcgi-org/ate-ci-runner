package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
)

const (
	// pipeGrace is how long output is still read after the command exited, because a daemon
	// that it started can keep the pipes open for ever.
	pipeGrace = 2 * time.Second
	// cancelGrace is how long POST /exec/{id}/cancel waits for the exec to end, so that the
	// next POST /exec does not find it running.
	cancelGrace = 5 * time.Second
)

// execRun is one started exec. The server keeps the last one until the next exec starts.
type execRun struct {
	id       string
	cancel   context.CancelFunc
	log      *execLog
	finished chan struct{}
}

// filesReadingReason refuses a process that could change files during a file request.
const filesReadingReason = "a file is being read in this actor"

// busyReasonLocked says which process blocks a session now, or returns "".
func (s *Server) busyReasonLocked() string {
	switch {
	case s.runnerStarted:
		return "runner already started in this single-use actor"
	case s.warming:
		return "warm in progress in this actor"
	case s.execRunning:
		return "another exec is running in this actor"
	}
	return ""
}

// reserveExec claims the actor for one exec and marks it as used, or writes a 409.
func (s *Server) reserveExec(w http.ResponseWriter) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	reason := s.busyReasonLocked()
	if reason == "" && s.filesReading > 0 {
		reason = filesReadingReason
	}
	if reason != "" {
		writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": reason})
		return false
	}
	s.execUsed = true
	s.execRunning = true
	return true
}

func (s *Server) releaseExec() {
	s.mu.Lock()
	s.execRunning = false
	clear(s.digests) // a write through a memory map can leave the times as they were
	s.mu.Unlock()
}

// handleExec stores the request and returns 202 before the workspace sync starts, because the
// Substrate router ends every request after 60 seconds.
func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	if !s.reserveExec(w) {
		return
	}
	tmpDir, err := os.MkdirTemp("", "ate-exec-")
	if err != nil {
		s.releaseExec()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	accepted := false
	defer func() {
		if !accepted {
			_ = os.RemoveAll(tmpDir)
			s.releaseExec()
		}
	}()
	fail := func(status int, err error) {
		writeJSON(w, status, map[string]any{"ok": false, "error": err.Error()})
	}

	maxBytes := s.cfg.MaxExecBodyBytes
	if maxBytes <= 0 {
		maxBytes = execapi.DefaultMaxBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	mr, err := r.MultipartReader()
	if err != nil {
		fail(http.StatusBadRequest, err)
		return
	}
	req, err := execapi.ReadRequest(mr, tmpDir)
	if err != nil {
		var maxErr *http.MaxBytesError
		var pathErr *os.PathError
		switch {
		case errors.As(err, &maxErr):
			fail(http.StatusRequestEntityTooLarge, fmt.Errorf("request body is larger than %d bytes", maxErr.Limit))
		case errors.As(err, &pathErr):
			fail(http.StatusInternalServerError, err)
		default:
			fail(http.StatusBadRequest, err)
		}
		return
	}
	workDir, err := validateAndCreateWorkDir(req.Meta.WorkDir, s.cfg.DefaultWorkDir)
	if err != nil {
		fail(http.StatusBadRequest, err)
		return
	}
	env, err := s.buildEnv(req.Meta.Env, workDir)
	if err != nil {
		fail(http.StatusBadRequest, err)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	run := &execRun{
		id:       uuid.NewString(),
		cancel:   cancel,
		log:      newExecLog(maxExecLogBytes),
		finished: make(chan struct{}),
	}
	s.mu.Lock()
	s.exec = run
	s.mu.Unlock()
	accepted = true
	go func() {
		defer cancel()
		s.runExec(ctx, run, req, env, tmpDir)
	}()
	writeJSON(w, http.StatusAccepted, execapi.StartResponse{OK: true, ExecID: run.id})
}

func (s *Server) runExec(ctx context.Context, run *execRun, req execapi.Request, env []string, tmpDir string) {
	start := time.Now()
	defer os.RemoveAll(tmpDir)
	code, err := s.syncAndRun(ctx, run.log, req, env, tmpDir)
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	if ctx.Err() != nil {
		errMsg = "cancelled"
	}
	dur := time.Since(start)
	s.logger.Info("exec finished",
		slog.String("exec_id", run.id),
		slog.Int("exit_code", code),
		slog.Duration("duration", dur),
		slog.String("error", errMsg),
	)
	// Release first: a reader that sees the end of the log can start the next exec at once.
	s.releaseExec()
	run.log.finish(code, errMsg, dur)
	close(run.finished)
}

// syncAndRun returns the exit code of the command. The error describes why the command did not
// run or did not end by itself; a command that exits with a failure is not an error.
func (s *Server) syncAndRun(ctx context.Context, log *execLog, req execapi.Request, env []string, tmpDir string) (int, error) {
	infra := func(err error) (int, error) {
		log.append(execapi.StreamErr, []byte("ate-ci-runner: "+err.Error()+"\n"))
		return execapi.ExitInfra, err
	}
	if err := (workspaceSync{dir: s.cfg.WorkspaceDir, env: env, req: req}).run(ctx); err != nil {
		return infra(fmt.Errorf("workspace sync failed: %w", err))
	}
	// The sandbox file system can be backed by memory, so free the uploads before the command.
	_ = os.RemoveAll(tmpDir)
	dir, err := s.resolveExecDir(req.Meta.ExecDir)
	if err != nil {
		return infra(err)
	}
	bin, err := lookPath(req.Meta.Command[0], env, dir)
	if err != nil {
		_, err = infra(err)
		return execapi.ExitNotFound, err
	}

	cmd := groupCommand(ctx, bin, req.Meta.Command[1:]...)
	cmd.Args[0] = req.Meta.Command[0]
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout = logWriter{log, execapi.StreamOut}
	cmd.Stderr = logWriter{log, execapi.StreamErr}
	if err := startCommand(cmd); err != nil {
		return infra(err)
	}
	err = waitCommand(cmd)
	if cmd.ProcessState == nil {
		return infra(err)
	}
	if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal()), fmt.Errorf("command was killed by signal %d (%s)", ws.Signal(), ws.Signal())
	}
	return cmd.ProcessState.ExitCode(), nil
}

// resolveExecDir runs after the sync, because the directory can come from the synced commit.
func (s *Server) resolveExecDir(rel string) (string, error) {
	base, err := filepath.EvalSymlinks(s.cfg.WorkspaceDir)
	if err != nil {
		if rel == "" && errors.Is(err, os.ErrNotExist) {
			return "", nil // like the warm command, run without a workspace
		}
		return "", fmt.Errorf("resolve workspace: %w", err)
	}
	if rel == "" {
		return base, nil
	}
	dir, err := filepath.EvalSymlinks(filepath.Join(base, rel))
	if err != nil {
		return "", fmt.Errorf("resolve exec_dir: %w", err)
	}
	if dir != base && !strings.HasPrefix(dir, base+string(os.PathSeparator)) {
		return "", fmt.Errorf("exec_dir %q resolves outside the workspace", rel)
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return "", fmt.Errorf("exec_dir %q is not a directory", rel)
	}
	return dir, nil
}

// groupCommand returns a command in its own process group that dies as a whole with ctx.
func groupCommand(ctx context.Context, bin string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = pipeGrace
	return cmd
}

// lookPath resolves name with the PATH of env, not the PATH of the agent. A name with a slash
// is relative to dir.
func lookPath(name string, env []string, dir string) (string, error) {
	executable := func(file string) bool {
		info, err := os.Stat(file)
		return err == nil && !info.IsDir() && info.Mode()&0o111 != 0
	}
	if strings.Contains(name, "/") {
		file := name
		if !filepath.IsAbs(file) {
			file = filepath.Join(dir, file)
		}
		if !executable(file) {
			return "", fmt.Errorf("%s: executable file not found", name)
		}
		return file, nil
	}
	for _, kv := range env {
		list, ok := strings.CutPrefix(kv, "PATH=")
		if !ok {
			continue
		}
		for _, p := range filepath.SplitList(list) {
			if file := filepath.Join(p, name); filepath.IsAbs(p) && executable(file) {
				return file, nil
			}
		}
	}
	return "", fmt.Errorf("%s: executable file not found in PATH", name)
}

// findExec returns the exec named in the request path, or writes a 404.
func (s *Server) findExec(w http.ResponseWriter, r *http.Request) *execRun {
	s.mu.Lock()
	run := s.exec
	s.mu.Unlock()
	if run == nil || run.id != r.PathValue("exec_id") {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "unknown exec_id"})
		return nil
	}
	return run
}

func (s *Server) handleExecLogs(w http.ResponseWriter, r *http.Request) {
	run := s.findExec(w, r)
	if run == nil {
		return
	}
	offset, wait := 0, execapi.DefaultLogWait
	if raw := r.URL.Query().Get("offset"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid offset"})
			return
		}
		offset = n
	}
	if raw := r.URL.Query().Get("wait"); raw != "" {
		sec, err := strconv.Atoi(raw)
		if err != nil || sec < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid wait"})
			return
		}
		wait = time.Duration(min(sec, int(execapi.MaxLogWait/time.Second))) * time.Second
	}
	res, err := run.log.poll(r.Context(), offset, wait)
	switch {
	case errors.Is(err, errLogOffset):
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
	case err == nil:
		writeJSON(w, http.StatusOK, res)
	}
}

func (s *Server) handleExecCancel(w http.ResponseWriter, r *http.Request) {
	run := s.findExec(w, r)
	if run == nil {
		return
	}
	run.cancel()
	done := true
	select {
	case <-run.finished:
	case <-time.After(cancelGrace):
		done = false
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "done": done})
}
