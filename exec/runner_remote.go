package exec

import (
	"context"
	"errors"
	"time"

	communicator "github.com/turbot/go-exec-communicator"
	"github.com/turbot/go-exec-communicator/remote"
	"github.com/turbot/go-exec-communicator/shared"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// remoteDisconnectGrace bounds how long a cancelled remote execution waits for
// the communicator's session goroutine to observe the disconnect before the
// runner returns. The connection is already closed at that point, so a slow
// acknowledgement must not keep the query (or its goroutine) alive.
const remoteDisconnectGrace = 5 * time.Second

// runRemoteCommand executes command through the configured communicator,
// capturing standard output and standard error into separate buffers and
// reporting the remote exit status.
//
// Cancellation semantics: when ctx ends (query cancellation or timeout) the
// connection is disconnected immediately, which terminates the remote
// session, and the runner does not wait more than remoteDisconnectGrace for
// the session to acknowledge it. Partial output is discarded by the caller, so
// no execution body keeps feeding a result that can no longer be observed.
func runRemoteCommand(ctx context.Context, comm communicator.Communicator, command string) (*commandOutput, error) {
	if command == "" {
		// Empty command returns zero rows
		return &commandOutput{}, nil
	}

	stdout := newOutputBuffer()
	stderr := newOutputBuffer()

	cmd := &remote.Cmd{
		Command: command,
		Stdout:  stdout,
		Stderr:  stderr,
	}

	// Wait and retry until we establish the connection. The retry context is a
	// child of ctx so a cancelled query aborts the connection attempt too.
	retryCtx, cancelRetry := context.WithTimeout(ctx, comm.Timeout())
	o := shared.Outputter{}
	err := communicator.Retry(retryCtx, func() error {
		return comm.Connect(&o)
	})
	cancelRetry()
	if err != nil {
		if ctx.Err() != nil {
			// The query was cancelled or timed out while connecting; report a
			// cancelled run rather than a spurious connection error.
			return &commandOutput{Cancelled: true}, nil
		}
		plugin.Logger(ctx).Error("runRemoteCommand", "connection_error", err)
		return nil, err
	}

	// Ensure the connection is released on every path. Disconnect is
	// idempotent for the supported communicators.
	defer func() {
		if err := comm.Disconnect(); err != nil {
			plugin.Logger(ctx).Error("runRemoteCommand", "disconnection_failure", err)
		}
	}()

	// Start in a goroutine: some communicators block inside Start for the whole
	// life of the command, and cancellation must be able to close the
	// connection while that happens.
	startCh := make(chan error, 1)
	go func() {
		startCh <- comm.Start(cmd)
	}()

	select {
	case err = <-startCh:
		if err != nil {
			if ctx.Err() != nil {
				_ = comm.Disconnect()
				return &commandOutput{Cancelled: true}, nil
			}
			plugin.Logger(ctx).Error("runRemoteCommand", "command_start_error", err)
			return nil, err
		}
	case <-ctx.Done():
		// Cancelled before the command was started: close the connection so no
		// session can begin emitting output.
		_ = comm.Disconnect()
		return &commandOutput{Cancelled: true}, nil
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	out := &commandOutput{}
	var waitErr error

	select {
	case waitErr = <-waitCh:
	case <-ctx.Done():
		// Query cancelled or timed out: terminate the remote session by
		// closing the connection, then stop waiting for output.
		_ = comm.Disconnect()
		timer := time.NewTimer(remoteDisconnectGrace)
		defer timer.Stop()
		select {
		case <-waitCh:
		case <-timer.C:
		}
		out.Cancelled = true
		out.StdoutOutput = stdout.Bytes()
		out.StderrOutput = stderr.Bytes()
		return out, nil
	}

	out.StdoutOutput = stdout.Bytes()
	out.StderrOutput = stderr.Bytes()

	if waitErr != nil {
		var exitErr *remote.ExitError
		if errors.As(waitErr, &exitErr) {
			out.ExitCode = exitErr.ExitStatus
		} else {
			// A communicator-level failure (not a plain non-zero exit). Keep
			// the captured output but surface the failure.
			plugin.Logger(ctx).Error("runRemoteCommand", "cmd_wait", "command_error", waitErr)
			return nil, waitErr
		}
	}

	return out, nil
}
