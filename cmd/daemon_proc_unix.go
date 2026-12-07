//go:build !windows

package cmd

import (
	"os"
	"os/exec"
	"syscall"
)

// configureChildProcess puts the child into its own process group so that
// terminal-generated signals (Ctrl-C) reach only the daemon. The daemon then
// stops the router and the forwarder in a deterministic order.
func configureChildProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// signalStop asks the child to terminate gracefully.
func signalStop(proc *os.Process) error {
	return proc.Signal(syscall.SIGTERM)
}
