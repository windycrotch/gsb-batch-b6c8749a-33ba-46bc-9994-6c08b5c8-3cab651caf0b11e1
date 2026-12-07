//go:build windows

package main

import (
	"os/exec"
	"syscall"
	"testing"
)

const (
	winCreateNewProcessGroup = 0x00000200
	winCtrlBreakEvent        = 1
)

var (
	winKernel32                = syscall.NewLazyDLL("kernel32.dll")
	winProcGenerateConsoleCtrl = winKernel32.NewProc("GenerateConsoleCtrlEvent")
)

// configureServerCmd puts the compiled server into its own console process
// group so a CTRL_BREAK event can be targeted at it. Go's os.Process.Signal
// only supports TerminateProcess on Windows and would hard-kill the server
// without running its signal handler.
func configureServerCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: winCreateNewProcessGroup}
}

// sendServerSignal delivers a graceful shutdown signal to the real server
// process. On Windows this is a console CTRL_BREAK event (the Go runtime maps
// it to SIGINT, which the server handles); on Unix it is SIGTERM.
func sendServerSignal(t *testing.T, cmd *exec.Cmd) error {
	t.Helper()
	r1, _, callErr := winProcGenerateConsoleCtrl.Call(
		uintptr(winCtrlBreakEvent),
		uintptr(cmd.Process.Pid),
	)
	if r1 == 0 {
		return callErr
	}
	return nil
}
