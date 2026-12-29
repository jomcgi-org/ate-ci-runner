package agent

import (
	"os/exec"
	"sync"
)

// Every agent command must use runCommand or the startCommand/waitCommand
// pair. The PID 1 reaper leaves their exit statuses for os/exec.
var directChildren = struct {
	sync.Mutex
	byPID map[int]*exec.Cmd
}{byPID: make(map[int]*exec.Cmd)}

func startCommand(cmd *exec.Cmd) error {
	// Even a child that exits before Start returns must be registered before
	// the reaper can inspect it.
	directChildren.Lock()
	defer directChildren.Unlock()
	if err := cmd.Start(); err != nil {
		return err
	}
	directChildren.byPID[cmd.Process.Pid] = cmd
	return nil
}

func waitCommand(cmd *exec.Cmd) error {
	err := cmd.Wait()
	directChildren.Lock()
	// Wait can finish draining pipes after the kernel has reused this PID.
	if pid := cmd.Process.Pid; directChildren.byPID[pid] == cmd {
		delete(directChildren.byPID, pid)
	}
	directChildren.Unlock()
	return err
}

func runCommand(cmd *exec.Cmd) error {
	if err := startCommand(cmd); err != nil {
		return err
	}
	return waitCommand(cmd)
}
