//go:build !windows

package exec

import (
	"os/exec"
	"sync"
	"syscall"
)

// processTree tracks the POSIX process group of a child process tree.
type processTree struct {
	once sync.Once
}

// prepareProcessGroup makes the child the leader of its own process group so
// that cancellation can terminate the entire tree, not only the shell.
func prepareProcessGroup(cmd *exec.Cmd) *processTree {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	return &processTree{}
}

// attach is a no-op on POSIX: the process group is established at start.
func (p *processTree) attach(*exec.Cmd) {}

// kill terminates the child and every process in its group.
func (p *processTree) kill(cmd *exec.Cmd) {
	if p == nil || cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	p.once.Do(func() {
		// Negative pid targets the whole process group.
		if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
			_ = cmd.Process.Kill()
		}
	})
}

// release has nothing to release on POSIX.
func (p *processTree) release() {}
