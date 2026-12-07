package exec

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// Roles understood by TestHelperProcess via EXEC_HELPER_ROLE.
const (
	helperRoleEnv = "EXEC_HELPER_ROLE"

	helperEmit              = "emit"
	helperEmitFail          = "emit_fail"
	helperCancel            = "cancel"
	helperEchoStdout        = "echo_stdout"
	helperConcurrentRoleTag = "concurrent"
)

// TestHelperProcess is not a real test: it is the child process body used by
// the table tests. The helper runs when EXEC_HELPER_ROLE is a known value; a
// normal `go test` run leaves it unset and the helper is a no-op.
func TestHelperProcess(t *testing.T) {
	role := os.Getenv(helperRoleEnv)
	if role == "" {
		return
	}

	switch role {
	case helperEmit:
		fmt.Print("alpha\nbravo\n")
		fmt.Fprint(os.Stderr, "seven\nnine\n")
		os.Exit(0)
	case helperEmitFail:
		fmt.Print("alpha\nbravo\n")
		fmt.Fprint(os.Stderr, "seven\nnine\n")
		os.Exit(7)
	case helperEchoStdout:
		// Output then exit non-zero, so tests can prove stdout is preserved
		// separately from stderr on failure.
		fmt.Print("only-stdout\n")
		os.Exit(3)
	case helperConcurrentRoleTag:
		// The command qual is passed as a positional argument; echo it on
		// stdout only so cross-talk between concurrent runs is detectable.
		fmt.Printf("id=%s\n", lastArg())
		os.Exit(0)
	case helperCancel:
		marker := os.Getenv("EXEC_HELPER_MARKER")
		fmt.Println("started")
		time.Sleep(300 * time.Millisecond)
		// If the process tree is killed on cancellation this file never appears.
		_ = os.WriteFile(marker, []byte("still running"), 0o600)
		time.Sleep(10 * time.Second)
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper role %q\n", role)
		os.Exit(2)
	}
}

// lastArg returns the final positional argument, which is how a command qual
// reaches the helper when it is used as the interpreter's trailing argument.
func lastArg() string {
	if len(os.Args) == 0 {
		return ""
	}
	return os.Args[len(os.Args)-1]
}

// TestCommandOutputSplitLines covers the line splitting contract shared by both
// tables: one row per line, trailing newline does not create a phantom row,
// CRLF is stripped, blank interior lines are kept, and no line is duplicated.
func TestCommandOutputSplitLines(t *testing.T) {
	cases := map[string][]string{
		"":                  nil,
		"a":                 {"a"},
		"a\n":               {"a"},
		"a\nb\n":            {"a", "b"},
		"a\r\nb\r\n":        {"a", "b"},
		"a\n\nb\n":          {"a", "", "b"},
		"\n":                {""},
		"a\n\n":             {"a", ""},
		"one\ntwo\nthree\n": {"one", "two", "three"},
	}
	for input, want := range cases {
		got := splitLines([]byte(input))
		if len(got) != len(want) {
			t.Errorf("splitLines(%q) = %#v, want %#v", input, got, want)
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("splitLines(%q)[%d] = %q, want %q", input, i, got[i], want[i])
			}
		}
	}
}

// TestCommandOutputAsRows checks the per-stream numbering and the guarantee
// that each source line maps to exactly one row, without spawning a process.
func TestCommandOutputAsRows(t *testing.T) {
	out := commandOutput{
		StdoutOutput: []byte("alpha\nbravo\ncharlie\n"),
		StderrOutput: []byte("seven\nnine\n"),
		ExitCode:     0,
	}
	rows := out.asRows()

	want := []outputRow{
		{Line: "alpha", Stream: streamStdout, LineNumber: 1},
		{Line: "bravo", Stream: streamStdout, LineNumber: 2},
		{Line: "charlie", Stream: streamStdout, LineNumber: 3},
		{Line: "seven", Stream: streamStderr, LineNumber: 1},
		{Line: "nine", Stream: streamStderr, LineNumber: 2},
	}
	if len(rows) != len(want) {
		t.Fatalf("got %d rows, want %d: %#v", len(rows), len(want), rows)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("row %d = %#v, want %#v", i, rows[i], want[i])
		}
	}

	// No line is duplicated on its stream: the count of distinct lines equals
	// the count of rows, and the rows match the source lines one for one.
	seen := map[[2]string]int{}
	for _, row := range rows {
		seen[[2]string{row.Stream, row.Line}]++
	}
	for key, count := range seen {
		if count != 1 {
			t.Errorf("line %q on stream %q emitted %d times", key[1], key[0], count)
		}
	}

	// Line numbers restart at 1 for each stream and increase by one.
	for _, stream := range []string{streamStdout, streamStderr} {
		next := 1
		for _, row := range rows {
			if row.Stream != stream {
				continue
			}
			if row.LineNumber != next {
				t.Errorf("stream %q line number %d, want %d", stream, row.LineNumber, next)
			}
			next++
		}
	}
}

// TestRunLocalCommandSuccessAndFailure drives the local runner end to end via a
// helper process, asserting both streams and the exit code on success and
// failure, and that failure does not move stdout into stderr.
func TestRunLocalCommandSuccessAndFailure(t *testing.T) {
	run := func(t *testing.T, role string) *commandOutput {
		t.Helper()
		t.Setenv(helperRoleEnv, role)
		conf := execConfig{Interpreter: helperInterpreter("TestHelperProcess")}
		d, _ := newTestQueryData("helper", newTestConnection(conf))
		out, err := runLocalCommand(testContext(t), d, nil)
		if err != nil {
			t.Fatalf("runLocalCommand(%s): %v", role, err)
		}
		return out
	}

	t.Run("success", func(t *testing.T) {
		out := run(t, helperEmit)
		if out.ExitCode != 0 {
			t.Errorf("exit code = %d, want 0", out.ExitCode)
		}
		if got, want := string(out.StdoutOutput), "alpha\nbravo\n"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if got, want := string(out.StderrOutput), "seven\nnine\n"; got != want {
			t.Errorf("stderr = %q, want %q", got, want)
		}
		if out.Cancelled {
			t.Error("success run reported as cancelled")
		}
	})

	t.Run("non-zero exit", func(t *testing.T) {
		out := run(t, helperEmitFail)
		if out.ExitCode != 7 {
			t.Errorf("exit code = %d, want 7", out.ExitCode)
		}
		if got, want := string(out.StdoutOutput), "alpha\nbravo\n"; got != want {
			t.Errorf("stdout on failure = %q, want %q", got, want)
		}
		if got, want := string(out.StderrOutput), "seven\nnine\n"; got != want {
			t.Errorf("stderr on failure = %q, want %q", got, want)
		}
		if out.Cancelled {
			t.Error("failed run reported as cancelled")
		}
	})

	t.Run("stdout only, non-zero exit", func(t *testing.T) {
		out := run(t, helperEchoStdout)
		if out.ExitCode != 3 {
			t.Errorf("exit code = %d, want 3", out.ExitCode)
		}
		if got, want := string(out.StdoutOutput), "only-stdout\n"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if got := string(out.StderrOutput); got != "" {
			t.Errorf("stderr = %q, want empty", got)
		}
	})
}

// TestRunLocalCommandCancelReapsProcess asserts that cancelling the context
// kills the local child so it never reaches the point of writing its marker
// file, and that the runner reports the run as cancelled without blocking.
func TestRunLocalCommandCancelReapsProcess(t *testing.T) {
	marker := t.TempDir() + string(os.PathSeparator) + "marker.txt"
	t.Setenv(helperRoleEnv, helperCancel)
	t.Setenv("EXEC_HELPER_MARKER", marker)

	conf := execConfig{Interpreter: helperInterpreter("TestHelperProcess")}
	d, _ := newTestQueryData("helper", newTestConnection(conf))

	ctx, cancel := context.WithCancel(testContext(t))
	started := make(chan struct{})
	go func() {
		// Give the child time to start, then cancel.
		time.Sleep(150 * time.Millisecond)
		close(started)
		cancel()
	}()

	done := make(chan struct{})
	var out *commandOutput
	var err error
	go func() {
		out, err = runLocalCommand(ctx, d, nil)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("runLocalCommand did not return after cancellation")
	}
	<-started

	if err != nil {
		t.Fatalf("runLocalCommand returned error: %v", err)
	}
	if out == nil || !out.Cancelled {
		t.Fatalf("expected cancelled result, got %#v", out)
	}

	// Give any surviving child time to attempt its write before we check.
	time.Sleep(500 * time.Millisecond)
	if _, statErr := os.Stat(marker); statErr == nil {
		t.Fatalf("child process survived cancellation and wrote %s", marker)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unexpected stat error for %s: %v", marker, statErr)
	}
}

// TestRunLocalCommandCancelDoesNotLeakOutput asserts partial output is not
// reported as a completed result when cancellation wins.
func TestRunLocalCommandCancelDoesNotLeakOutput(t *testing.T) {
	t.Setenv(helperRoleEnv, helperCancel)
	conf := execConfig{Interpreter: helperInterpreter("TestHelperProcess")}
	d, _ := newTestQueryData("helper", newTestConnection(conf))

	ctx, cancel := context.WithTimeout(testContext(t), 200*time.Millisecond)
	defer cancel()

	out, err := runLocalCommand(ctx, d, nil)
	if err != nil {
		t.Fatalf("runLocalCommand returned error: %v", err)
	}
	if out == nil || !out.Cancelled {
		t.Fatalf("expected cancelled result, got %#v", out)
	}
}

// TestConcurrentLocalCommandsDoNotCrossTalk runs several local executions in
// parallel and asserts each one only sees its own output.
func TestConcurrentLocalCommandsDoNotCrossTalk(t *testing.T) {
	t.Setenv(helperRoleEnv, helperConcurrentRoleTag)
	const workers = 8
	type outcome struct {
		id  int
		out *commandOutput
		err error
	}
	results := make(chan outcome, workers)
	ctx := testContext(t)

	for i := 0; i < workers; i++ {
		go func(id int) {
			command := strconv.Itoa(id)
			conf := execConfig{Interpreter: helperInterpreter("TestHelperProcess")}
			d, _ := newTestQueryData(command, newTestConnection(conf))
			out, err := runLocalCommand(ctx, d, nil)
			results <- outcome{id: id, out: out, err: err}
		}(i)
	}

	for i := 0; i < workers; i++ {
		res := <-results
		if res.err != nil {
			t.Fatalf("worker %d: %v", res.id, res.err)
		}
		wantOut := fmt.Sprintf("id=%d\n", res.id)
		if got := string(res.out.StdoutOutput); got != wantOut {
			t.Errorf("worker %d stdout = %q, want %q", res.id, got, wantOut)
		}
		if got := string(res.out.StderrOutput); got != "" {
			t.Errorf("worker %d leaked stderr %q", res.id, got)
		}
	}
}
