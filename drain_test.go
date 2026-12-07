package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// startTrackedServer starts a Server on a random loopback port and stops it
// (gracefully) when the test finishes.
func startTrackedServer(t *testing.T, user, password string, drainTimeout time.Duration) *Server {
	t.Helper()
	srv, err := NewServer("127.0.0.1:0", user, password, drainTimeout)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() {
		_ = srv.Serve()
	}()
	t.Cleanup(func() {
		srv.Shutdown()
	})
	return srv
}

// waitForStats polls the manager snapshot until want reports true or the
// timeout elapses.
func waitForStats(t *testing.T, srv *Server, timeout time.Duration, want func(Stats) bool) Stats {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var st Stats
	for time.Now().Before(deadline) {
		st = srv.Stats()
		if want(st) {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	st = srv.Stats()
	t.Fatalf("stats condition not met within %s; last snapshot=%+v", timeout, st)
	return st
}

// waitDialRefused polls a TCP dial until it fails (the port is closed / the
// listener stopped accepting). It returns nil once a dial is refused.
func waitDialRefused(addr string, within time.Duration) error {
	deadline := time.Now().Add(within)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			lastErr = errors.New("dial unexpectedly succeeded")
		} else {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("no dial attempt made")
	}
	return lastErr
}

// freeClosedPort returns a loopback address whose port has just been released
// by a closed listener (used as an unroutable/refused SOCKS target).
func freeClosedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// readFullWithDeadline is a small helper for client-side assertions.
func readFullWithDeadline(t *testing.T, c net.Conn, size int, timeout time.Duration) []byte {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, size)
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("read %d bytes: %v", size, err)
	}
	_ = c.SetReadDeadline(time.Time{})
	return buf
}

// safeBuffer is a mutex-protected bytes.Buffer for subprocess output.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

var ansiEscapeRe = regexp.MustCompile("\x1b\\[[0-9;]*m")

func stripANSI(s string) string { return ansiEscapeRe.ReplaceAllString(s, "") }

var listenAddrRe = regexp.MustCompile(`listen ok (\d+\.\d+\.\d+\.\d+:\d+)`)

func waitForListenAddr(t *testing.T, out *safeBuffer, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if m := listenAddrRe.FindStringSubmatch(stripANSI(out.String())); m != nil {
			return m[1]
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server never reported its listen address; output:\n%s", stripANSI(out.String()))
	return ""
}

func waitForOutput(t *testing.T, out *safeBuffer, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(stripANSI(out.String()), substr) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("output did not contain %q within %s; output:\n%s", substr, timeout, stripANSI(out.String()))
}

var shutdownSummaryRe = regexp.MustCompile(
	`socksserver shutdown summary: accepted=(\d+) finished=(\d+) forced_closed=(\d+) active=(\d+)`,
)

type parsedSummary struct {
	Accepted     int64
	Finished     int64
	ForcedClosed int64
	Active       int64
}

func parseShutdownSummary(raw string) *parsedSummary {
	m := shutdownSummaryRe.FindStringSubmatch(stripANSI(raw))
	if m == nil {
		return nil
	}
	vals := make([]int64, 4)
	for i := range vals {
		vals[i], _ = strconv.ParseInt(m[i+1], 10, 64)
	}
	return &parsedSummary{Accepted: vals[0], Finished: vals[1], ForcedClosed: vals[2], Active: vals[3]}
}

// ---------------------------------------------------------------------------
// accounting across every terminal lifecycle path
// ---------------------------------------------------------------------------

// TestConnectionCountingEachPath verifies that a single accepted connection is
// counted exactly once (accepted=1, finished=1, forced=0, active=0) no matter
// how its lifecycle ends: bad handshake, unacceptable method, auth failure,
// malformed/truncated request, dial refusal, normal echo, or early client
// disconnect.
func TestConnectionCountingEachPath(t *testing.T) {
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	t.Run("bad_socks_version", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		c, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Write([]byte{0x04, 0x01, 0x00}); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = c.Read(make([]byte, 16)) // server closes after version error

		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v, want exactly one finished connection", st)
		}
	})

	t.Run("no_acceptable_method", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second) // no-auth server
		c, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// Offer only username/password (0x02); a no-auth server must reply 0xFF.
		if _, err := c.Write([]byte{0x05, 0x01, 0x02}); err != nil {
			t.Fatal(err)
		}
		resp := readFullWithDeadline(t, c, 2, 2*time.Second)
		if resp[0] != 0x05 || resp[1] != 0xff {
			t.Fatalf("method response = %x, want 05ff", resp)
		}
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st.Finished != 1 || st.Accepted != 1 || st.ForcedClosed != 0 {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("auth_failure", func(t *testing.T) {
		srv := startTrackedServer(t, "alice", "secret123", 5*time.Second)
		c, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Write([]byte{0x05, 0x01, 0x02}); err != nil {
			t.Fatal(err)
		}
		method := readFullWithDeadline(t, c, 2, 2*time.Second)
		if method[1] != 0x02 {
			t.Fatalf("method = %x, want 0502", method)
		}
		auth := []byte{0x01, 0x05}
		auth = append(auth, "alice"...)
		auth = append(auth, 0x08)
		auth = append(auth, "wrongpass"...)
		if _, err := c.Write(auth); err != nil {
			t.Fatal(err)
		}
		authResp := readFullWithDeadline(t, c, 2, 2*time.Second)
		if authResp[1] != 0x01 {
			t.Fatalf("auth status = %x, want failure 01", authResp)
		}
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("bad_address_type", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		c, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Write([]byte{0x05, 0x01, 0x00}); err != nil {
			t.Fatal(err)
		}
		if resp := readFullWithDeadline(t, c, 2, 2*time.Second); resp[1] != 0x00 {
			t.Fatalf("method response = %x", resp)
		}
		// VER CMD RSV ATYP=0x09 (unsupported) with no address bytes.
		if _, err := c.Write([]byte{0x05, 0x01, 0x00, 0x09}); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = c.Read(make([]byte, 16))
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("truncated_request", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		c, err := net.DialTimeout("tcp", srv.Addr(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write([]byte{0x05, 0x01, 0x00}); err != nil { // method
			t.Fatal(err)
		}
		if resp := readFullWithDeadline(t, c, 2, 2*time.Second); resp[1] != 0x00 {
			t.Fatalf("method response = %x", resp)
		}
		if _, err := c.Write([]byte{0x05, 0x01, 0x00}); err != nil { // only 3 header bytes
			t.Fatal(err)
		}
		_ = c.Close() // cut the stream so ReadFull hits EOF
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("dial_refused_sends_socks_failure", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		deadTarget := freeClosedPort(t)

		// socks5Connect reads the full 10-byte reply and reports REP != 0.
		_, err := socks5Connect(srv.Addr(), deadTarget, "", "")
		if err == nil {
			t.Fatal("expected SOCKS failure reply for refused target, got success")
		}
		if !strings.Contains(err.Error(), "connect failed with code 5") {
			t.Fatalf("error = %v, want SOCKS REP=5 (connection refused)", err)
		}
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("normal_echo_then_close", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
		if err != nil {
			t.Fatal(err)
		}
		msg := []byte("counting normal path")
		if _, err := c.Write(msg); err != nil {
			t.Fatal(err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 3*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("echo = %q, want %q", got, msg)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		st := waitForStats(t, srv, 2*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v", st)
		}
	})

	t.Run("client_early_disconnect", func(t *testing.T) {
		srv := startTrackedServer(t, "", "", 5*time.Second)
		c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
		if err != nil {
			t.Fatal(err)
		}
		msg := []byte("before early disconnect")
		if _, err := c.Write(msg); err != nil {
			t.Fatal(err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 3*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("echo = %q, want %q", got, msg)
		}
		// Abrupt client-side teardown while the proxy is still forwarding.
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		st := waitForStats(t, srv, 3*time.Second, func(s Stats) bool { return s.Active == 0 })
		if st != (Stats{Accepted: 1, Finished: 1, ForcedClosed: 0, Active: 0}) {
			t.Fatalf("counts = %+v (must not double count from the two relay directions)", st)
		}
	})
}

// TestDialReplyCodeMapping locks the portable dial-error -> RFC1928 REP mapping,
// including the distinct Winsock codes returned on Windows.
func TestDialReplyCodeMapping(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want byte
	}{
		{"posix refused", syscall.Errno(111), socksRepConnectionRefused},
		{"winsock refused", wsaECONNREFUSED, socksRepConnectionRefused},
		{"winsock host unreachable", wsaEHOSTUNREACH, socksRepHostUnreachable},
		{"winsock net unreachable", wsaENETUNREACH, socksRepNetworkUnreachable},
		{"winsock timeout", wsaETIMEDOUT, socksRepHostUnreachable},
		{"generic failure", errors.New("boom"), socksRepGeneralFailure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := socksReplyCodeForDialError(tc.err); got != tc.want {
				t.Fatalf("REP = 0x%02x, want 0x%02x", got, tc.want)
			}
		})
	}
}

// TestShutdownSummaryFormat ensures the canonical line carries the three
// required numbers with stable keys.
func TestShutdownSummaryFormat(t *testing.T) {
	line := formatShutdownSummary(Stats{Accepted: 12, Finished: 10, ForcedClosed: 2, Active: 0})
	if !strings.Contains(line, "accepted=12") ||
		!strings.Contains(line, "finished=10") ||
		!strings.Contains(line, "forced_closed=2") {
		t.Fatalf("summary line missing required fields: %s", line)
	}
	if s := parseShutdownSummary(line); s == nil ||
		s.Accepted != 12 || s.Finished != 10 || s.ForcedClosed != 2 {
		t.Fatalf("summary did not round-trip: %+v", s)
	}
}

// TestReadmeDocumentsDrainTimeout guards the requirement that the configurable
// drain ceiling (with its default) appears in the README options table.
func TestReadmeDocumentsDrainTimeout(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	readme, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), "README.md"))
	if err != nil {
		t.Fatalf("read README: %v", err)
	}
	text := string(readme)
	if !strings.Contains(text, "-drain-timeout") {
		t.Fatal("README command-line table must document -drain-timeout")
	}
	if !strings.Contains(text, "30s") {
		t.Fatal("README must state the default drain timeout (30s)")
	}
}

// ---------------------------------------------------------------------------
// drain behavior at the Server API level
// ---------------------------------------------------------------------------

// TestDrainWaitsForActiveConnections verifies that after Shutdown starts the
// listener rejects new connections while already-established connections keep
// forwarding, and that the drain completes naturally with exact counts.
func TestDrainWaitsForActiveConnections(t *testing.T) {
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	srv := startTrackedServer(t, "", "", 8*time.Second)

	const n = 3
	clients := make([]net.Conn, n)
	for i := range clients {
		c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
		if err != nil {
			t.Fatalf("client %d connect: %v", i, err)
		}
		msg := []byte(fmt.Sprintf("drain-ping-%d", i))
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("client %d write: %v", i, err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 3*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("client %d echo mismatch", i)
		}
		clients[i] = c
	}
	t.Cleanup(func() {
		for _, c := range clients {
			_ = c.Close()
		}
	})

	go srv.Shutdown()
	select {
	case <-srv.AcceptStopped():
	case <-time.After(5 * time.Second):
		t.Fatal("AcceptStopped not signaled after Shutdown")
	}

	if err := waitDialRefused(srv.Addr(), 2*time.Second); err != nil {
		t.Fatalf("new connections must be rejected during drain: %v", err)
	}

	// Existing connections must still be able to send and receive.
	for i, c := range clients {
		msg := []byte(fmt.Sprintf("during-drain-%d", i))
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("in-drain client %d write: %v", i, err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 5*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("in-drain client %d echo mismatch", i)
		}
	}

	// Let every active connection end normally inside the ceiling.
	for _, c := range clients {
		_ = c.Close()
	}

	select {
	case <-srv.ShutdownDone():
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not complete after clients closed")
	}

	st := srv.Stats()
	if st != (Stats{Accepted: n, Finished: n, ForcedClosed: 0, Active: 0}) {
		t.Fatalf("final stats = %+v, want accepted/finished=%d forced=0", st, n)
	}
}

// TestDrainForceClosesTimedOutConnections verifies the timeout path: idle
// connections survive past the ceiling, are force-closed and counted in the
// forced bucket, the process-level Shutdown still returns (exit code 0 is the
// main wiring's responsibility, covered by the binary E2E).
func TestDrainForceClosesTimedOutConnections(t *testing.T) {
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	srv := startTrackedServer(t, "", "", 4*time.Second)

	const n = 4
	clients := make([]net.Conn, n)
	for i := range clients {
		c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
		if err != nil {
			t.Fatalf("client %d connect: %v", i, err)
		}
		msg := []byte(fmt.Sprintf("force-ping-%d", i))
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("client %d write: %v", i, err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 3*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("client %d echo mismatch", i)
		}
		clients[i] = c
	}
	t.Cleanup(func() {
		for _, c := range clients {
			_ = c.Close()
		}
	})

	shutdownFinished := make(chan struct{})
	go func() {
		srv.Shutdown()
		close(shutdownFinished)
	}()

	select {
	case <-srv.AcceptStopped():
	case <-time.After(5 * time.Second):
		t.Fatal("AcceptStopped not signaled")
	}

	if err := waitDialRefused(srv.Addr(), 2*time.Second); err != nil {
		t.Fatalf("new connections must be rejected during drain: %v", err)
	}

	// While the ceiling is still running, an established connection must
	// still forward data.
	ping := []byte("still-forwarding-before-deadline")
	if _, err := clients[0].Write(ping); err != nil {
		t.Fatalf("pre-deadline write: %v", err)
	}
	if got := readFullWithDeadline(t, clients[0], len(ping), 8*time.Second); !bytes.Equal(got, ping) {
		t.Fatalf("pre-deadline echo mismatch: got %q", got)
	}

	// Clients stay idle: the drain ceiling must force-close all of them.
	select {
	case <-shutdownFinished:
	case <-time.After(15 * time.Second):
		t.Fatal("Shutdown with force-close did not return in time")
	}

	st := srv.Stats()
	if st.Accepted != n || st.Finished != 0 || st.ForcedClosed != n || st.Active != 0 {
		t.Fatalf("final stats = %+v, want accepted=finished0 forced=%d active0", st, n)
	}
	if st.Finished+st.ForcedClosed != st.Accepted {
		t.Fatalf("accounting invariant broken: %+v", st)
	}

	for i, c := range clients {
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := c.Read(make([]byte, 1)); err == nil {
			t.Errorf("held client %d was not closed by force drain", i)
		}
	}
}

// TestConcurrentConnectAndDisconnectAccounting hammers the server with many
// concurrent connections using mixed lifetimes (full echo, immediate close,
// partial write then close, linger then close). After all clients are gone the
// manager must report every accepted connection finished exactly once.
func TestConcurrentConnectAndDisconnectAccounting(t *testing.T) {
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	srv := startTrackedServer(t, "", "", 10*time.Second)

	const workers = 40
	var wg sync.WaitGroup
	var opened int64
	var failed int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
			if err != nil {
				atomic.AddInt64(&failed, 1)
				t.Errorf("worker %d connect failed: %v", id, err)
				return
			}
			atomic.AddInt64(&opened, 1)

			msg := []byte(fmt.Sprintf("churn-%d", id))
			switch id % 4 {
			case 0: // full echo then clean close
				if _, err := c.Write(msg); err != nil {
					t.Errorf("worker %d write: %v", id, err)
				}
				buf := make([]byte, len(msg))
				if _, err := io.ReadFull(c, buf); err != nil {
					t.Errorf("worker %d read: %v", id, err)
				} else if !bytes.Equal(buf, msg) {
					t.Errorf("worker %d echo mismatch", id)
				}
				_ = c.Close()
			case 1: // connect then immediately disconnect
				_ = c.Close()
			case 2: // partial write, disconnect without reading
				_, _ = c.Write(msg[:4])
				_ = c.Close()
			case 3: // echo, linger briefly, then disconnect
				if _, err := c.Write(msg); err != nil {
					t.Errorf("worker %d write: %v", id, err)
				}
				buf := make([]byte, len(msg))
				if _, err := io.ReadFull(c, buf); err != nil {
					t.Errorf("worker %d read: %v", id, err)
				}
				time.Sleep(20 * time.Millisecond)
				_ = c.Close()
			}
		}(i)
	}
	wg.Wait()

	if atomic.LoadInt64(&failed) != 0 {
		t.Fatalf("%d clients failed to connect", failed)
	}
	if got := atomic.LoadInt64(&opened); got != workers {
		t.Fatalf("opened=%d, want %d", got, workers)
	}

	st := waitForStats(t, srv, 5*time.Second, func(s Stats) bool {
		return s.Active == 0 && s.Accepted == workers
	})
	if st.Finished != workers || st.ForcedClosed != 0 {
		t.Fatalf("post-churn stats = %+v, want all %d finished naturally", st, workers)
	}

	// A final graceful shutdown must keep the identity accepted == finished.
	srv.Shutdown()
	st = srv.Stats()
	if st.Accepted != workers || st.Finished != workers || st.ForcedClosed != 0 || st.Active != 0 {
		t.Fatalf("post-shutdown stats = %+v", st)
	}
	if st.Finished+st.ForcedClosed != st.Accepted {
		t.Fatalf("summary identity violated under concurrency: %+v", st)
	}
}

// TestDrainWithConcurrentChurn mixes a shutdown with connections closing at
// staggered times during the drain and a hold-out group that reaches the
// deadline. The summary identity must hold and active must reach zero.
func TestDrainWithConcurrentChurn(t *testing.T) {
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	srv := startTrackedServer(t, "", "", 5*time.Second)

	const closeGroup = 20
	const holdGroup = 10
	const total = closeGroup + holdGroup

	type clientInfo struct {
		c net.Conn
	}
	var mu sync.Mutex
	clients := make(map[int]net.Conn, total)

	for i := 0; i < total; i++ {
		c, err := socks5Connect(srv.Addr(), echoAddr, "", "")
		if err != nil {
			t.Fatalf("setup client %d: %v", i, err)
		}
		msg := []byte(fmt.Sprintf("churn-drain-%d", i))
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("setup write %d: %v", i, err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 3*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("setup echo %d mismatch", i)
		}
		mu.Lock()
		clients[i] = c
		mu.Unlock()
	}
	t.Cleanup(func() {
		mu.Lock()
		for _, c := range clients {
			_ = c.Close()
		}
		mu.Unlock()
	})

	go srv.Shutdown()
	<-srv.AcceptStopped()

	// Stagger the close-group disconnects across the drain window.
	var wg sync.WaitGroup
	for i := 0; i < closeGroup; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			time.Sleep(time.Duration(id*15) * time.Millisecond)
			mu.Lock()
			c := clients[id]
			mu.Unlock()
			_ = c.Close()
		}(i)
	}
	wg.Wait()

	select {
	case <-srv.ShutdownDone():
	case <-time.After(15 * time.Second):
		t.Fatal("shutdown with churn did not finish")
	}

	st := srv.Stats()
	if st.Accepted != total || st.Active != 0 {
		t.Fatalf("stats = %+v, want accepted=%d active=0", st, total)
	}
	if st.Finished+st.ForcedClosed != st.Accepted {
		t.Fatalf("summary identity violated: %+v", st)
	}
	// The hold group (ids closeGroup..total-1) never closed and must be the
	// forced bucket; allow scheduling slack only in the boundary case where a
	// staggered close was delayed past the ceiling by a loaded race run.
	if st.ForcedClosed > holdGroup || st.Finished < closeGroup {
		t.Fatalf("buckets unexpected: finished=%d forced=%d (want ~%d/%d)",
			st.Finished, st.ForcedClosed, closeGroup, holdGroup)
	}
}

// ---------------------------------------------------------------------------
// real compiled binary, real signal entry point
// ---------------------------------------------------------------------------

func buildServerBinary(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	repoRoot := filepath.Dir(thisFile)

	binName := "socksserver-e2e"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)

	goBin, err := exec.LookPath("go")
	if err != nil {
		alt := filepath.Join(runtime.GOROOT(), "bin", "go")
		if _, statErr := os.Stat(alt); statErr == nil {
			goBin = alt
		} else {
			t.Skip("go toolchain not available for real-binary build")
		}
	}

	// Use the default build flags so this build reuses the compilation cache
	// already populated by the `go test` build (adding -trimpath or forcing
	// CGO_ENABLED would change cache keys and rebuild the dependency tree).
	// The outer `go test` has already resolved every module from the local
	// module cache, so the nested build is fully offline-capable; GOPROXY=off
	// also avoids multi-minute proxy timeouts in restricted networks.
	buildCmd := exec.Command(goBin, "build", "-o", binPath, ".")
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "GOPROXY=off")
	var buildOut safeBuffer
	buildCmd.Stdout = &buildOut
	buildCmd.Stderr = &buildOut
	if err := buildCmd.Run(); err != nil {
		t.Fatalf("build compiled server failed: %v\n%s", err, buildOut.String())
	}
	return binPath
}

type binaryDrainCase struct {
	name         string
	user         string
	pass         string
	drain        string
	hold         bool
	wantAccepted int64
	wantFinished int64
	wantForced   int64
}

// TestRealBinaryGracefulShutdown is the acceptance-grade end-to-end check:
// it compiles the actual entry point, runs it against a local TCP echo target
// in both no-auth and RFC1929 auth modes, delivers a real shutdown signal,
// and verifies port rejection, in-drain forwarding, the summary counts and
// exit code 0 (including the force-timeout bucket).
func TestRealBinaryGracefulShutdown(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-binary E2E in -short mode")
	}

	binPath := buildServerBinary(t)
	echoLn, echoAddr := startEchoServer(t)
	defer echoLn.Close()

	cases := []binaryDrainCase{
		{name: "noauth_graceful", user: "", pass: "", drain: "8s", hold: false,
			wantAccepted: 3, wantFinished: 3, wantForced: 0},
		{name: "auth_graceful", user: "alice", pass: "secret123", drain: "8s", hold: false,
			wantAccepted: 3, wantFinished: 3, wantForced: 0},
		{name: "noauth_force_timeout", user: "", pass: "", drain: "3s", hold: true,
			wantAccepted: 3, wantFinished: 0, wantForced: 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runBinaryDrainCase(t, binPath, echoAddr, tc)
		})
	}
}

func runBinaryDrainCase(t *testing.T, binPath, echoAddr string, tc binaryDrainCase) {
	t.Helper()

	var out safeBuffer
	args := []string{"-l", "127.0.0.1:0", "-nolog", "1", "-loglevel", "info", "-drain-timeout", tc.drain}
	if tc.user != "" {
		args = append(args, "-u", tc.user, "-p", tc.pass)
	}
	cmd := exec.Command(binPath, args...)
	cmd.Dir = t.TempDir()
	cmd.Stdout = &out
	cmd.Stderr = &out
	configureServerCmd(cmd)

	if err := cmd.Start(); err != nil {
		t.Fatalf("start compiled server: %v", err)
	}
	// Reap unconditionally; the buffered channel lets the Wait goroutine exit
	// even if the test gives up early. Cleanup only forces termination.
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})

	proxyAddr := waitForListenAddr(t, &out, 20*time.Second)

	const k = 3
	clients := make([]net.Conn, k)
	for i := 0; i < k; i++ {
		c, err := socks5Connect(proxyAddr, echoAddr, tc.user, tc.pass)
		if err != nil {
			t.Fatalf("setup client %d (user=%q): %v\nserver output:\n%s", i, tc.user, err, stripANSI(out.String()))
		}
		msg := []byte(fmt.Sprintf("binary-%s-%d", tc.name, i))
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("setup write %d: %v", i, err)
		}
		if got := readFullWithDeadline(t, c, len(msg), 5*time.Second); !bytes.Equal(got, msg) {
			t.Fatalf("setup echo %d mismatch: %q vs %q", i, got, msg)
		}
		clients[i] = c
	}
	t.Cleanup(func() {
		for _, c := range clients {
			_ = c.Close()
		}
	})

	// Real signal to the real process entry point.
	if err := sendServerSignal(t, cmd); err != nil {
		t.Skipf("graceful signal delivery unavailable in this environment (%v); "+
			"in-process Server drain tests exercise the same shutdown path", err)
	}

	// The server closes the listener before emitting this marker.
	waitForOutput(t, &out, "new connections rejected", 10*time.Second)

	if err := waitDialRefused(proxyAddr, 3*time.Second); err != nil {
		t.Fatalf("post-signal new TCP connection was not rejected: %v\noutput:\n%s", err, stripANSI(out.String()))
	}

	// An established connection must still exchange data during the drain.
	ping := []byte("during-drain-through-real-binary")
	_ = clients[0].SetDeadline(time.Now().Add(8 * time.Second))
	if _, err := clients[0].Write(ping); err != nil {
		t.Fatalf("in-drain write on established conn: %v\noutput:\n%s", err, stripANSI(out.String()))
	}
	got := make([]byte, len(ping))
	if _, err := io.ReadFull(clients[0], got); err != nil {
		t.Fatalf("in-drain read on established conn: %v\noutput:\n%s", err, stripANSI(out.String()))
	}
	_ = clients[0].SetDeadline(time.Time{})
	if !bytes.Equal(got, ping) {
		t.Fatalf("in-drain echo mismatch: got %q want %q", got, ping)
	}

	if !tc.hold {
		for _, c := range clients {
			_ = c.Close()
		}
	}

	select {
	case err := <-waitCh:
		if err != nil {
			t.Fatalf("compiled server exited non-zero: %v\noutput:\n%s", err, stripANSI(out.String()))
		}
	case <-time.After(25 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("compiled server did not exit after drain\noutput:\n%s", stripANSI(out.String()))
	}

	summary := parseShutdownSummary(out.String())
	if summary == nil {
		t.Fatalf("missing shutdown summary log in server output:\n%s", stripANSI(out.String()))
	}
	if summary.Accepted != tc.wantAccepted ||
		summary.Finished != tc.wantFinished ||
		summary.ForcedClosed != tc.wantForced ||
		summary.Active != 0 {
		t.Fatalf("summary = %+v, want accepted=%d finished=%d forced_closed=%d active=0\noutput:\n%s",
			summary, tc.wantAccepted, tc.wantFinished, tc.wantForced, stripANSI(out.String()))
	}
	if summary.Finished+summary.ForcedClosed != summary.Accepted {
		t.Fatalf("summary accounting identity violated: %+v", summary)
	}

	if tc.hold {
		for i, c := range clients {
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, err := c.Read(make([]byte, 1)); err == nil {
				t.Errorf("held client %d remained open after timeout force-close", i)
			}
		}
	}
}
