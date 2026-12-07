package exec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	communicator "github.com/turbot/go-exec-communicator"
	"github.com/turbot/go-exec-communicator/remote"
	"github.com/turbot/go-exec-communicator/shared"
	"golang.org/x/crypto/ssh"
)

// echoServer is a local stand-in SSH server used only to exercise the remote
// protocol path of the plugin. It is NOT a production endpoint: it speaks the
// subset of the SSH protocol the communicator needs (session channel + pty-req
// + exec + stdout/stderr/exit-status) and records sessions so tests can assert
// the protocol interaction happens and the connection is severed on cancel.
type echoServer struct {
	t    *testing.T
	host string
	port int

	mu           sync.Mutex
	sessions     int
	disconnected int
	tornDown     int
}

func newEchoServer(t *testing.T) *echoServer {
	t.Helper()
	hostKey, err := newTestHostSigner()
	if err != nil {
		t.Fatalf("generate host key: %v", err)
	}
	config := &ssh.ServerConfig{
		// Use "none" auth first so the SSH communicator's password auth is not
		// needed; the communicator itself always sends password as a fallback,
		// so also accept a password to keep the exchange realistic.
		PasswordCallback: func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
			return nil, nil
		},
	}
	config.AddHostKey(hostKey)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &echoServer{
		t:    t,
		host: "127.0.0.1",
		port: listener.Addr().(*net.TCPAddr).Port,
	}

	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go srv.handleConn(conn, config)
		}
	}()

	return srv
}

func (s *echoServer) handleConn(rawConn net.Conn, config *ssh.ServerConfig) {
	sshConn, chans, reqs, err := ssh.NewServerConn(rawConn, config)
	if err != nil {
		return
	}
	defer sshConn.Close()

	// Answer keepalive global requests so long commands are not torn down by
	// the client's keepalive machinery.
	go func() {
		for req := range reqs {
			if req.WantReply {
				_ = req.Reply(true, nil)
			}
		}
	}()

	done := make(chan struct{})
	// connClosed is closed once this connection ends, releasing session bodies
	// that are still sleeping.
	connClosed := make(chan struct{})
	go func() {
		for newChannel := range chans {
			if newChannel.ChannelType() != "session" {
				_ = newChannel.Reject(ssh.UnknownChannelType, "only session channels")
				continue
			}
			channel, requests, err := newChannel.Accept()
			if err != nil {
				continue
			}
			go s.handleSession(channel, requests, connClosed)
		}
		close(done)
	}()

	// Wait for the client to close, then record the disconnect and release any
	// in-flight session bodies.
	_ = sshConn.Wait()
	<-done
	s.mu.Lock()
	s.disconnected++
	s.mu.Unlock()
	close(connClosed)
}

func (s *echoServer) handleSession(channel ssh.Channel, requests <-chan *ssh.Request, connClosed <-chan struct{}) {
	defer channel.Close()

	// The communicator requests a pty for unix targets before exec; accept it
	// and exec requests, reject everything else.
	ptyAllocated := false
	started := false
	for req := range requests {
		switch req.Type {
		case "pty-req":
			ptyAllocated = true
			if req.WantReply {
				_ = req.Reply(true, nil)
			}
			continue
		case "exec":
		default:
			if req.WantReply {
				_ = req.Reply(false, nil)
			}
			continue
		}
		if started {
			_ = req.Reply(false, nil)
			continue
		}

		var payload struct{ Command string }
		if err := ssh.Unmarshal(req.Payload, &payload); err != nil {
			_ = req.Reply(false, nil)
			continue
		}
		_ = req.Reply(true, nil)
		started = true

		s.mu.Lock()
		s.sessions++
		sessionID := s.sessions
		s.mu.Unlock()

		status := s.runSession(channel, payload.Command, sessionID, connClosed, ptyAllocated)
		_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{uint32(status)}))
		return
	}
}

// runSession emulates command execution. Commands are control strings of the
// form "emit:<stdout>|<stderr>|<exit>" or "sleep:<duration>". It returns the
// exit status and never writes after the channel is closed.
//
// Note: the communicator always requests a pty for unix SSH targets, and a
// real OpenSSH host would merge the two streams onto the terminal. This
// stand-in deliberately keeps them on separate channels (normal data for
// stdout, extended data for stderr) so the plugin's stream-attribution and
// framing can be exercised independently of that transport limitation.
func (s *echoServer) runSession(channel ssh.Channel, command string, sessionID int, connClosed <-chan struct{}, ptyAllocated bool) int {
	// Real SSH servers receive the command followed by a newline.
	command = strings.TrimSpace(command)
	s.t.Logf("stand-in server executing %q (pty=%t)", command, ptyAllocated)
	switch {
	case strings.HasPrefix(command, "emit:"):
		body := strings.TrimPrefix(command, "emit:")
		parts := strings.Split(body, "|")
		for len(parts) < 3 {
			parts = append(parts, "")
		}
		stdoutText := strings.ReplaceAll(parts[0], `\n`, "\n")
		stderrText := strings.ReplaceAll(parts[1], `\n`, "\n")
		status, _ := strconv.Atoi(parts[2])
		if stdoutText != "" {
			_, _ = channel.Write([]byte(stdoutText))
		}
		// The SSH channel extended-data stream carries stderr.
		if stderrText != "" {
			_, _ = channel.Stderr().Write([]byte(stderrText))
		}
		_ = channel.CloseWrite()
		return status
	case strings.HasPrefix(command, "sleep:"):
		duration, err := time.ParseDuration(strings.TrimPrefix(command, "sleep:"))
		if err != nil {
			return 2
		}
		fmt.Fprintf(channel, "session=%d\n", sessionID)
		_ = channel.CloseWrite()
		select {
		case <-time.After(duration):
			// If the client disconnected, this write fails; that is the signal
			// that the execution body was actually severed.
			_, _ = channel.Stderr().Write([]byte("finished\n"))
			return 0
		case <-connClosed:
			// The connection was closed by the client; the session body must
			// stop rather than keep writing into a dead channel.
			s.mu.Lock()
			s.tornDown++
			s.mu.Unlock()
			return 130
		}
	default:
		fmt.Fprintf(channel.Stderr(), "unsupported command %q\n", command)
		_ = channel.CloseWrite()
		return 2
	}
}

func (s *echoServer) sessionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions
}

func (s *echoServer) disconnectedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disconnected
}

func (s *echoServer) tornDownCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tornDown
}

// config builds an execConfig pointing at the stand-in server.
func (s *echoServer) config() execConfig {
	protocol := "ssh"
	host := s.host
	port := s.port
	user := "tester"
	password := "password"
	return execConfig{
		Protocol: &protocol,
		Host:     &host,
		Port:     &port,
		User:     &user,
		Password: &password,
	}
}

// TestRemoteCommandSuccessAndFailure exercises runRemoteCommand against the
// stand-in SSH server and asserts the remote path produces the same field
// semantics as the local path: separate streams and the true exit code on both
// success and failure.
func TestRemoteCommandSuccessAndFailure(t *testing.T) {
	server := newEchoServer(t)
	comm, err := communicator.New(shared.ConnectionInfo{
		Type:     "ssh",
		Host:     server.host,
		Port:     uint16(server.port),
		User:     "tester",
		Password: "password",
		Timeout:  "10s",
	})
	if err != nil {
		t.Fatalf("new communicator: %v", err)
	}

	run := func(command string) *commandOutput {
		t.Helper()
		out, err := runRemoteCommand(testContext(t), comm, command)
		if err != nil {
			t.Fatalf("runRemoteCommand(%q): %v", command, err)
		}
		return out
	}

	t.Run("success", func(t *testing.T) {
		out := run(`emit:alpha\nbravo|seven\nnine|0`)
		if out.ExitCode != 0 {
			t.Errorf("exit code = %d, want 0", out.ExitCode)
		}
		if got, want := string(out.StdoutOutput), "alpha\nbravo"; got != want {
			t.Errorf("stdout = %q, want %q", got, want)
		}
		if got, want := string(out.StderrOutput), "seven\nnine"; got != want {
			t.Errorf("stderr = %q, want %q", got, want)
		}
	})

	t.Run("non-zero exit", func(t *testing.T) {
		out := run(`emit:alpha\nbravo|seven\nnine|7`)
		if out.ExitCode != 7 {
			t.Errorf("exit code = %d, want 7", out.ExitCode)
		}
		if got, want := string(out.StdoutOutput), "alpha\nbravo"; got != want {
			t.Errorf("stdout on failure = %q, want %q", got, want)
		}
		if got, want := string(out.StderrOutput), "seven\nnine"; got != want {
			t.Errorf("stderr on failure = %q, want %q", got, want)
		}
	})
}

// TestRemoteCommandCancelDisconnects asserts cancellation closes the
// connection promptly and the remote session body stops writing.
func TestRemoteCommandCancelDisconnects(t *testing.T) {
	server := newEchoServer(t)
	comm, err := communicator.New(shared.ConnectionInfo{
		Type:     "ssh",
		Host:     server.host,
		Port:     uint16(server.port),
		User:     "tester",
		Password: "password",
		Timeout:  "10s",
	})
	if err != nil {
		t.Fatalf("new communicator: %v", err)
	}

	ctx, cancel := context.WithTimeout(testContext(t), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	out, err := runRemoteCommand(ctx, comm, "sleep:5s")
	if err != nil {
		t.Fatalf("runRemoteCommand: %v", err)
	}
	if out == nil || !out.Cancelled {
		t.Fatalf("expected cancelled result, got %#v", out)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("cancellation took too long: %s", elapsed)
	}
	if server.sessionCount() == 0 {
		t.Fatal("server never started a session")
	}

	// The connection must actually be closed and the session body must stop
	// rather than run to completion.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if server.disconnectedCount() > 0 && server.tornDownCount() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if server.disconnectedCount() == 0 {
		t.Fatal("remote connection was not disconnected after cancellation")
	}
	if server.tornDownCount() == 0 {
		t.Fatal("remote session body kept running after cancellation")
	}
}

// TestRemoteCommandEmptyCommand asserts an empty command neither connects nor
// streams anything.
func TestRemoteCommandEmptyCommand(t *testing.T) {
	server := newEchoServer(t)
	comm, err := communicator.New(shared.ConnectionInfo{
		Type:     "ssh",
		Host:     server.host,
		Port:     uint16(server.port),
		User:     "tester",
		Password: "password",
		Timeout:  "10s",
	})
	if err != nil {
		t.Fatalf("new communicator: %v", err)
	}
	out, err := runRemoteCommand(testContext(t), comm, "")
	if err != nil {
		t.Fatalf("runRemoteCommand: %v", err)
	}
	if out == nil {
		t.Fatal("expected a non-nil result for an empty command")
	}
	if len(out.StdoutOutput) != 0 || len(out.StderrOutput) != 0 {
		t.Errorf("empty command produced output: %#v", out)
	}
	if server.sessionCount() != 0 {
		t.Errorf("empty command started %d sessions", server.sessionCount())
	}
}

// TestRemoteCommandProtocolErrorReporting asserts a communicator-level failure
// surfaces as an error rather than a bogus result row.
func TestRemoteCommandProtocolErrorReporting(t *testing.T) {
	ctx, cancel := context.WithTimeout(testContext(t), 5*time.Second)
	defer cancel()

	// Nothing listens on this port, so connection establishment fails and the
	// runner must report an error instead of a result row with an exit code.
	unreachable, err := communicator.New(shared.ConnectionInfo{
		Type:     "ssh",
		Host:     "127.0.0.1",
		Port:     1,
		User:     "tester",
		Password: "password",
		Timeout:  "1s",
	})
	if err != nil {
		t.Fatalf("new communicator: %v", err)
	}
	if _, err := runRemoteCommand(ctx, unreachable, "emit:x||0"); err == nil {
		t.Fatal("expected connection error")
	}
}

func TestRemoteCommandNonExitErrorIsReturned(t *testing.T) {
	comm := &failingCommunicator{startErr: errors.New("transport down")}
	_, err := runRemoteCommand(testContext(t), comm, "anything")
	if err == nil {
		t.Fatal("expected error from failing communicator")
	}
}

// failingCommunicator is a minimal communicator that fails at a chosen step.
type failingCommunicator struct {
	startErr error
}

func (c *failingCommunicator) Connect(*shared.Outputter) error { return nil }
func (c *failingCommunicator) Disconnect() error               { return nil }
func (c *failingCommunicator) Timeout() time.Duration          { return time.Second }
func (c *failingCommunicator) ScriptPath() string              { return "" }
func (c *failingCommunicator) Start(cmd *remote.Cmd) error {
	cmd.Init()
	if c.startErr != nil {
		return c.startErr
	}
	cmd.SetExitStatus(0, nil)
	return nil
}
func (c *failingCommunicator) Upload(string, io.Reader) error       { return nil }
func (c *failingCommunicator) UploadScript(string, io.Reader) error { return nil }
func (c *failingCommunicator) UploadDir(string, string) error       { return nil }
