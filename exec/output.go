package exec

import (
	"bytes"
)

// Stream names reported by exec_command_line.
const (
	streamStdout = "stdout"
	streamStderr = "stderr"
)

// commandOutput is the result of a single command execution, regardless of
// whether the command ran locally or on a remote host. Both output streams are
// always captured separately so the two exec tables can expose identical
// semantics on both paths.
type commandOutput struct {
	StdoutOutput []byte
	StderrOutput []byte
	ExitCode     int

	// Cancelled is set when the execution was stopped because the query
	// context ended (cancel or timeout). Such a run must not be reported as a
	// normal result and its partial output must not be streamed.
	Cancelled bool
}

// stdoutLines returns the standard output split into lines. Each element is
// emitted at most once, in source order.
func (o *commandOutput) stdoutLines() []string {
	return splitLines(o.StdoutOutput)
}

// stderrLines returns the standard error split into lines. Each element is
// emitted at most once, in source order.
func (o *commandOutput) stderrLines() []string {
	return splitLines(o.StderrOutput)
}

// asResult maps a completed execution onto the single row returned by
// exec_command. Both streams and the exit code are always populated, regardless
// of whether the command succeeded or failed, and independently of the
// local/remote execution path.
func (o *commandOutput) asResult() commandResult {
	return commandResult{
		StdoutOutput: string(o.StdoutOutput),
		StderrOutput: string(o.StderrOutput),
		ExitCode:     o.ExitCode,
	}
}

// asRows maps a completed execution onto the rows returned by
// exec_command_line. Every line is emitted once, tagged with the stream that
// produced it, and numbered from 1 within that stream.
func (o *commandOutput) asRows() []outputRow {
	var rows []outputRow
	for i, line := range o.stdoutLines() {
		rows = append(rows, outputRow{Line: line, Stream: streamStdout, LineNumber: i + 1})
	}
	for i, line := range o.stderrLines() {
		rows = append(rows, outputRow{Line: line, Stream: streamStderr, LineNumber: i + 1})
	}
	return rows
}

// splitLines splits data on "\n" and drops a trailing "\r" from each line,
// matching bufio.ScanLines. A final line is only returned when there is data
// after the last newline, so a trailing newline does not produce an extra
// empty row. Blank lines between newlines are preserved.
func splitLines(data []byte) []string {
	var lines []string
	for len(data) > 0 {
		idx := bytes.IndexByte(data, '\n')
		if idx < 0 {
			lines = append(lines, trimTrailingCR(string(data)))
			break
		}
		lines = append(lines, trimTrailingCR(string(data[:idx])))
		data = data[idx+1:]
	}
	return lines
}

func trimTrailingCR(s string) string {
	if len(s) > 0 && s[len(s)-1] == '\r' {
		return s[:len(s)-1]
	}
	return s
}
