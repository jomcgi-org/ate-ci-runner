package agent

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// StartZombieReaper collects adopted children when the agent is Linux PID 1.
// Install the signal handler before starting warmup, then drain any prior exits.
func StartZombieReaper(ctx context.Context, logger *slog.Logger) {
	exits := make(chan os.Signal, 1)
	signal.Notify(exits, unix.SIGCHLD)
	go func() {
		defer signal.Stop(exits)
		for ctx.Err() == nil {
			retry, err := reapOrphans()
			if err != nil {
				logger.Warn("cannot reap adopted child", "error", err)
			}
			var rescan <-chan time.Time
			if retry {
				// A direct child's exit can hide more zombies behind it.
				// SIGCHLD coalesces, and cmd.Wait may still be draining pipes
				// after it collects that exit, so recheck independently.
				rescan = time.After(10 * time.Millisecond)
			}
			select {
			case <-ctx.Done():
				return
			case <-exits:
			case <-rescan:
			}
		}
	}()
}

// reapOrphans returns true if an exit reserved for cmd.Wait blocked the scan.
func reapOrphans() (bool, error) {
	directChildren.Lock()
	defer directChildren.Unlock()
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
		switch err {
		case unix.EINTR:
			continue
		case unix.ECHILD:
			return false, nil
		case nil:
		default:
			return false, err
		}
		// x/sys leaves the siginfo_t union opaque. Linux si_pid is its
		// first field for SIGCHLD, following three ints and pointer alignment
		// (see Go's internal/syscall/unix.SiginfoChild).
		const pidOffset = 12 + 4*(strconv.IntSize/64)
		pid := int(*(*int32)(unsafe.Add(unsafe.Pointer(&info), pidOffset)))
		if pid <= 0 {
			return false, nil
		}
		if directChildren.byPID[pid] != nil {
			return true, nil
		}
		// Never wait for -1: a direct child could exit between the two calls.
		if _, err := unix.Wait4(pid, nil, unix.WNOHANG, nil); err != nil && err != unix.EINTR && err != unix.ECHILD {
			return false, err
		}
	}
}
