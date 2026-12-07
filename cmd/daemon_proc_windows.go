//go:build windows

package cmd

import (
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// createNewProcessGroup puts the child into its own console process group,
// so that Ctrl-C / Ctrl-Break typed in the terminal do not reach the children
// directly. The daemon receives the console event and then stops the router
// and the forwarder in a deterministic order.
const createNewProcessGroup = 0x00000200

// configureChildProcess detaches the child from the daemon's console signal
// handling on Windows.
func configureChildProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: createNewProcessGroup}
}

// signalStop asks the child to terminate gracefully. Go's os.Process.Signal
// cannot deliver SIGTERM on Windows, so a Ctrl-Break console event is sent to
// the child's process group instead; Go delivers it as os.Interrupt, which
// both child commands handle.
func signalStop(proc *os.Process) error {
	err := windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(proc.Pid))
	if err != nil {
		return proc.Kill()
	}
	return nil
}
