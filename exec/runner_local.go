package exec

import (
	"context"
	"errors"
	"os/exec"
	"sync"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// localWaitDelay bounds how long Wait is prepared to keep reading the child's
// output pipes after the child itself has exited. This protects against
// orphaned grandchildren that inherited the pipe handles and would otherwise
// keep a copying goroutine (and the query) blocked forever.
const localWaitDelay = 2 * time.Second

// runLocalCommand executes command locally, always capturing standard output
// and standard error into separate buffers and reporting the child exit code.
//
// Cancellation semantics: when ctx ends (query cancellation or timeout) the
// whole local process tree is killed and the partial output is discarded. No
// child or grandchild is left alive writing into the stdout/stderr pipes.
func runLocalCommand(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (*commandOutput, error) {
	if err := ctx.Err(); err != nil {
		return &commandOutput{Cancelled: true}, nil
	}

	cmd, err := prepareCommand(ctx, d, h)
	if err != nil {
		plugin.Logger(ctx).Error("runLocalCommand", "prepare_command_error", err)
		return nil, err
	}
	if cmd == nil {
		// Empty command returns zero rows
		return &commandOutput{}, nil
	}

	stdout := newOutputBuffer()
	stderr := newOutputBuffer()
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	// If the command exits but an orphaned grandchild still holds the pipe,
	// Wait forcibly closes the pipes once WaitDelay expires.
	cmd.WaitDelay = localWaitDelay
	tree := prepareProcessGroup(cmd)

	if err := cmd.Start(); err != nil {
		plugin.Logger(ctx).Error("runLocalCommand", "command_start_error", err)
		return nil, err
	}
	tree.attach(cmd)

	// Watch for cancellation while the command runs. The watcher is stopped
	// once Wait returns so the process tree is not killed after a normal exit.
	stopped := make(chan struct{})
	var stopOnce sync.Once
	stopWatcher := func() { stopOnce.Do(func() { close(stopped) }) }
	go func() {
		select {
		case <-ctx.Done():
			tree.kill(cmd)
		case <-stopped:
		}
	}()

	waitErr := cmd.Wait()
	stopWatcher()
	// Release the job handle (Windows) / no-op on POSIX now the child has
	// exited. This must happen even on cancellation, where kill already ran.
	tree.release()

	out := &commandOutput{
		StdoutOutput: stdout.Bytes(),
		StderrOutput: stderr.Bytes(),
	}
	if cmd.ProcessState != nil {
		out.ExitCode = cmd.ProcessState.ExitCode()
	}

	if ctx.Err() != nil {
		// Cancelled or timed out: the watcher killed the process tree. Report
		// the run as cancelled so the caller does not stream partial output as
		// if it were a complete result.
		out.Cancelled = true
		return out, nil
	}
	if errors.Is(waitErr, context.Canceled) || errors.Is(waitErr, context.DeadlineExceeded) {
		out.Cancelled = true
		return out, nil
	}

	// Non-zero exits are normal results, not errors: the exit code is reported
	// alongside the captured streams. Start/Wait failures that are not a plain
	// exit status are logged but do not discard the captured output.
	if waitErr != nil && !isExitError(waitErr) {
		plugin.Logger(ctx).Error("runLocalCommand", "cmd_wait", "command_error", waitErr)
	}

	return out, nil
}

func isExitError(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr)
}
