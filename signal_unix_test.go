//go:build !windows

package main

import (
	"os/exec"
	"syscall"
	"testing"
)

// configureServerCmd is a no-op on Unix: ordinary child processes receive
// SIGTERM directly via os.Process.Signal.
func configureServerCmd(_ *exec.Cmd) {}

// sendServerSignal sends SIGTERM to the real server process.
func sendServerSignal(t *testing.T, cmd *exec.Cmd) error {
	t.Helper()
	return cmd.Process.Signal(syscall.SIGTERM)
}
