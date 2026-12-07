package exec

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// newRemoteTestConnection builds a connection config pointing at the stand-in
// SSH server so the plugin's own remote path (GetCommunicator) is exercised.
func newRemoteTestConnection(server *echoServer) *plugin.Connection {
	return newTestConnection(server.config())
}

// TestTablesLocalRemoteFieldParity runs both tables over the local and remote
// paths and asserts the field semantics are identical: exec_command always
// reports stdout, stderr and exit_code separately on success and failure, and
// exec_command_line tags each line with its own stream, numbers it from 1
// within that stream, and never repeats a line.
func TestTablesLocalRemoteFieldParity(t *testing.T) {
	const (
		wantStdout = "alpha\nbravo\n"
		wantStderr = "seven\nnine\n"
	)
	// remoteCommand builds the stand-in server control string for a given exit.
	// It emits byte-identical output to the local helper process so the two
	// paths can be compared field for field.
	remoteCommand := func(status int) string {
		return "emit:alpha\\nbravo\\n|seven\\nnine\\n|" + itoa(status)
	}

	// Local execution is driven by the helper process.
	localConn := func(t *testing.T, role string) *plugin.Connection {
		t.Setenv(helperRoleEnv, role)
		return newTestConnection(execConfig{Interpreter: helperInterpreter("TestHelperProcess")})
	}

	cases := []struct {
		name      string
		exitCode  int
		localRole string
		remoteCmd string
	}{
		{name: "success", exitCode: 0, localRole: helperEmit, remoteCmd: remoteCommand(0)},
		{name: "non-zero exit", exitCode: 7, localRole: helperEmitFail, remoteCmd: remoteCommand(7)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newEchoServer(t)

			type single struct {
				path   string
				result commandResult
			}
			var singles []single

			// --- exec_command, local ---
			{
				d, rows := newTestQueryData("helper", localConn(t, tc.localRole))
				if _, err := listExecCommand(testContext(t), d, nil); err != nil {
					t.Fatalf("local listExecCommand: %v", err)
				}
				results := rows.results(t)
				if len(results) != 1 {
					t.Fatalf("local exec_command streamed %d rows, want 1", len(results))
				}
				singles = append(singles, single{path: "local", result: results[0]})
			}

			// --- exec_command, remote ---
			{
				d, rows := newTestQueryData(tc.remoteCmd, newRemoteTestConnection(server))
				if _, err := listExecCommand(testContext(t), d, nil); err != nil {
					t.Fatalf("remote listExecCommand: %v", err)
				}
				results := rows.results(t)
				if len(results) != 1 {
					t.Fatalf("remote exec_command streamed %d rows, want 1", len(results))
				}
				singles = append(singles, single{path: "remote", result: results[0]})
			}

			for _, got := range singles {
				if got.result.ExitCode != tc.exitCode {
					t.Errorf("%s exit_code = %d, want %d", got.path, got.result.ExitCode, tc.exitCode)
				}
				if got.result.StdoutOutput != wantStdout {
					t.Errorf("%s stdout_output = %q, want %q", got.path, got.result.StdoutOutput, wantStdout)
				}
				if got.result.StderrOutput != wantStderr {
					t.Errorf("%s stderr_output = %q, want %q", got.path, got.result.StderrOutput, wantStderr)
				}
			}
			// The two paths must agree field for field.
			if singles[0].result != singles[1].result {
				t.Errorf("local and remote exec_command results differ: %#v vs %#v", singles[0].result, singles[1].result)
			}

			// --- exec_command_line, local and remote ---
			var lineRows []struct {
				path string
				rows []outputRow
			}
			{
				d, rows := newTestQueryData("helper", localConn(t, tc.localRole))
				if _, err := listExecCommandLine(testContext(t), d, nil); err != nil {
					t.Fatalf("local listExecCommandLine: %v", err)
				}
				lineRows = append(lineRows, struct {
					path string
					rows []outputRow
				}{path: "local", rows: rows.outputRows(t)})
			}
			{
				d, rows := newTestQueryData(tc.remoteCmd, newRemoteTestConnection(server))
				if _, err := listExecCommandLine(testContext(t), d, nil); err != nil {
					t.Fatalf("remote listExecCommandLine: %v", err)
				}
				lineRows = append(lineRows, struct {
					path string
					rows []outputRow
				}{path: "remote", rows: rows.outputRows(t)})
			}

			wantRows := []outputRow{
				{Line: "alpha", Stream: streamStdout, LineNumber: 1},
				{Line: "bravo", Stream: streamStdout, LineNumber: 2},
				{Line: "seven", Stream: streamStderr, LineNumber: 1},
				{Line: "nine", Stream: streamStderr, LineNumber: 2},
			}
			for _, got := range lineRows {
				if len(got.rows) != len(wantRows) {
					t.Errorf("%s exec_command_line streamed %d rows, want %d: %#v", got.path, len(got.rows), len(wantRows), got.rows)
					continue
				}
				for i := range wantRows {
					if got.rows[i] != wantRows[i] {
						t.Errorf("%s row %d = %#v, want %#v", got.path, i, got.rows[i], wantRows[i])
					}
				}
			}
			if !rowsEqual(lineRows[0].rows, lineRows[1].rows) {
				t.Errorf("local and remote exec_command_line rows differ: %#v vs %#v", lineRows[0].rows, lineRows[1].rows)
			}
		})
	}
}

// TestTablesEmptyCommandReturnZeroRows asserts both tables return zero rows for
// an empty command, on both the local and remote paths, and that the remote
// path does not even open a session.
func TestTablesEmptyCommandReturnZeroRows(t *testing.T) {
	server := newEchoServer(t)

	t.Run("local", func(t *testing.T) {
		conn := newTestConnection(execConfig{})
		d1, rows1 := newTestQueryData("", conn)
		if _, err := listExecCommand(testContext(t), d1, nil); err != nil {
			t.Fatalf("listExecCommand: %v", err)
		}
		if rows1.len() != 0 {
			t.Errorf("exec_command returned %d rows for empty command, want 0", rows1.len())
		}
		d2, rows2 := newTestQueryData("", conn)
		if _, err := listExecCommandLine(testContext(t), d2, nil); err != nil {
			t.Fatalf("listExecCommandLine: %v", err)
		}
		if rows2.len() != 0 {
			t.Errorf("exec_command_line returned %d rows for empty command, want 0", rows2.len())
		}
	})

	t.Run("remote", func(t *testing.T) {
		conn := newRemoteTestConnection(server)
		d1, rows1 := newTestQueryData("", conn)
		if _, err := listExecCommand(testContext(t), d1, nil); err != nil {
			t.Fatalf("listExecCommand: %v", err)
		}
		if rows1.len() != 0 {
			t.Errorf("exec_command returned %d rows for empty command, want 0", rows1.len())
		}
		d2, rows2 := newTestQueryData("", conn)
		if _, err := listExecCommandLine(testContext(t), d2, nil); err != nil {
			t.Fatalf("listExecCommandLine: %v", err)
		}
		if rows2.len() != 0 {
			t.Errorf("exec_command_line returned %d rows for empty command, want 0", rows2.len())
		}
		if server.sessionCount() != 0 {
			t.Errorf("empty command opened %d remote sessions, want 0", server.sessionCount())
		}
	})
}

// TestTablesCancelledQueryStreamNoRows asserts a cancelled query streams no
// rows from either table on both paths.
func TestTablesCancelledQueryStreamNoRows(t *testing.T) {
	server := newEchoServer(t)

	t.Run("local cancellation", func(t *testing.T) {
		conn := newTestConnection(execConfig{Interpreter: helperInterpreter("TestHelperProcess")})
		t.Setenv(helperRoleEnv, helperCancel)

		ctx, cancel := context.WithTimeout(testContext(t), 300*time.Millisecond)
		defer cancel()

		d1, rows1 := newTestQueryData("helper", conn)
		if _, err := listExecCommand(ctx, d1, nil); err != nil && ctx.Err() == nil {
			t.Fatalf("listExecCommand: %v", err)
		}
		if rows1.len() != 0 {
			t.Errorf("exec_command streamed %d rows after cancellation", rows1.len())
		}
		d2, rows2 := newTestQueryData("helper", conn)
		if _, err := listExecCommandLine(ctx, d2, nil); err != nil && ctx.Err() == nil {
			t.Fatalf("listExecCommandLine: %v", err)
		}
		if rows2.len() != 0 {
			t.Errorf("exec_command_line streamed %d rows after cancellation", rows2.len())
		}
	})

	t.Run("remote cancellation", func(t *testing.T) {
		conn := newRemoteTestConnection(server)

		ctx, cancel := context.WithTimeout(testContext(t), 300*time.Millisecond)
		defer cancel()

		d1, rows1 := newTestQueryData("sleep:5s", conn)
		if _, err := listExecCommand(ctx, d1, nil); err != nil && ctx.Err() == nil {
			t.Fatalf("listExecCommand: %v", err)
		}
		if rows1.len() != 0 {
			t.Errorf("exec_command streamed %d rows after cancellation", rows1.len())
		}
		// The disconnect is observed by the server asynchronously; give it a
		// moment to notice the closed connection.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && server.disconnectedCount() == 0 {
			time.Sleep(10 * time.Millisecond)
		}
		if server.disconnectedCount() == 0 {
			t.Error("remote connection was not disconnected after cancellation")
		}
	})
}

// TestConcurrentQueriesOnSameConnectionIsolateOutput runs several queries
// against the one stand-in server connection in parallel and asserts each
// query only receives its own output, and that cancelling one does not disturb
// the others.
func TestConcurrentQueriesOnSameConnectionIsolateOutput(t *testing.T) {
	server := newEchoServer(t)
	conn := newRemoteTestConnection(server)

	// The communicator is created once per query by GetCommunicator, matching
	// how the plugin behaves: a shared connection config, independent
	// connections. Guard each query separately so a cancel of one query cannot
	// touch another.
	const workers = 5
	type outcome struct {
		id     int
		result commandResult
		err    error
	}
	results := make(chan outcome, workers)

	cancelCtx, cancelOne := context.WithCancel(testContext(t))
	defer cancelOne()

	for i := 0; i < workers; i++ {
		go func(id int) {
			command := "emit:worker" + itoa(id) + "\\n|" + "|0"
			d, rows := newTestQueryData(command, conn)
			ctx := testContext(t)
			if id == 0 {
				// Cancel this query almost immediately; the others must still
				// complete.
				ctx = cancelCtx
				go func() {
					time.Sleep(50 * time.Millisecond)
					cancelOne()
				}()
			}
			_, err := listExecCommand(ctx, d, nil)
			res := outcome{id: id, err: err}
			if got := rows.results(t); len(got) == 1 {
				res.result = got[0]
			}
			results <- res
		}(i)
	}

	for i := 0; i < workers; i++ {
		res := <-results
		if res.id == 0 {
			// The cancelled query either returned nothing or was stopped; it
			// must not have reported another worker's output.
			if res.err == nil && res.result.StdoutOutput != "" && res.result.StdoutOutput != "worker0\n" {
				t.Errorf("cancelled query reported foreign output %q", res.result.StdoutOutput)
			}
			continue
		}
		if res.err != nil {
			t.Fatalf("worker %d: %v", res.id, res.err)
		}
		want := "worker" + itoa(res.id) + "\n"
		if res.result.StdoutOutput != want {
			t.Errorf("worker %d stdout = %q, want %q", res.id, res.result.StdoutOutput, want)
		}
	}
}

func rowsEqual(a, b []outputRow) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func itoa(i int) string {
	return strconv.Itoa(i)
}
