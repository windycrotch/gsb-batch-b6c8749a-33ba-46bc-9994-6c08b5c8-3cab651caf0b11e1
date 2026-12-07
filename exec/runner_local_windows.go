//go:build windows

package exec

import (
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// processTree tracks the Windows Job Object that owns a child process tree.
type processTree struct {
	job  windows.Handle
	once sync.Once
}

// prepareProcessGroup puts the child in its own process group and returns the
// handle used later to terminate the whole tree.
func prepareProcessGroup(cmd *exec.Cmd) *processTree {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
	return &processTree{}
}

// attach associates the started child with a Job Object so its descendants are
// owned by the same tree.
func (p *processTree) attach(cmd *exec.Cmd) {
	if cmd.Process == nil {
		return
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return
	}

	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return
	}

	handle, err := windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE,
		false,
		uint32(cmd.Process.Pid),
	)
	if err != nil {
		_ = windows.CloseHandle(job)
		return
	}
	defer windows.CloseHandle(handle)

	if err := windows.AssignProcessToJobObject(job, handle); err != nil {
		_ = windows.CloseHandle(job)
		return
	}

	p.job = job
}

// kill terminates the child and every process it spawned, then closes the job
// handle so the kill-on-close guarantee also covers descendants created while
// we were shutting down.
func (p *processTree) kill(cmd *exec.Cmd) {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.job != 0 {
			_ = windows.TerminateJobObject(p.job, 1)
			_ = windows.CloseHandle(p.job)
			p.job = 0
		}
	})
	if cmd != nil && cmd.Process != nil {
		// Belt and braces: if assignment failed, at least kill the shell.
		_ = cmd.Process.Kill()
	}
}

// release closes the job handle without terminating anything. It is called
// after the command finishes normally so the handle does not leak.
func (p *processTree) release() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.job != 0 {
			_ = windows.CloseHandle(p.job)
			p.job = 0
		}
	})
}
