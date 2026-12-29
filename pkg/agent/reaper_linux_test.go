package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestZombieReaper(t *testing.T) {
	// Keep process-wide SIGCHLD handling and adoption isolated from the rest
	// of the suite. A Linux child subreaper can adopt grandchildren without
	// needing a new PID namespace or elevated privileges.
	if os.Getenv("ATE_TEST_SUBREAPER") != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestZombieReaper$")
		cmd.Env = append(os.Environ(), "ATE_TEST_SUBREAPER=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("subreaper: %v\n%s", err, out)
		}
		return
	}
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		t.Fatal(err)
	}

	// Leave a direct zombie waiting for its owner while the orphan exits.
	direct := exec.Command("/bin/sh", "-c", "exit 23")
	if err := startCommand(direct); err != nil {
		t.Fatal(err)
	}
	waitForZombie(t, direct.Process.Pid)
	if blocked, err := reapOrphans(); err != nil || !blocked {
		t.Fatalf("expected a reserved exit, got blocked=%v err=%v", blocked, err)
	}
	pid := startOrphan(t)
	if err := unix.Kill(pid, unix.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitForZombie(t, pid)
	StartZombieReaper(t.Context(), slog.Default())
	checkExitCode(t, waitCommand(direct), 23)
	waitForReaped(t, pid)

	// Force an exit after startup while many short commands are running.
	pid = startOrphan(t)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			for j := range 16 {
				code := (i + j) % 8
				err := runCommand(exec.Command("/bin/sh", "-c", fmt.Sprintf("exit %d", code)))
				checkExitCode(t, err, code)
			}
		})
	}
	if err := unix.Kill(pid, unix.SIGKILL); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	waitForReaped(t, pid)
}

func startOrphan(t *testing.T) int {
	t.Helper()
	var out bytes.Buffer
	cmd := exec.Command("/bin/sh", "-c", "sleep 30 >/dev/null 2>&1 & echo $!")
	cmd.Stdout = &out
	if err := runCommand(cmd); err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(out.String()))
	if err != nil || pid <= 0 {
		t.Fatalf("bad orphan PID %q", out.String())
	}
	return pid
}

func waitForZombie(t *testing.T, pid int) {
	t.Helper()
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			t.Fatalf("peek PID %d: %v", pid, err)
		}
		return
	}
}

func waitForReaped(t *testing.T, pid int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if unix.Kill(pid, 0) == unix.ESRCH {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("orphan PID %d still exists", pid)
}

func checkExitCode(t *testing.T, err error, code int) {
	t.Helper()
	var exit *exec.ExitError
	if (code == 0 && err != nil) || (code != 0 && (!errors.As(err, &exit) || exit.ExitCode() != code)) {
		t.Errorf("want exit %d, got %v", code, err)
	}
}
