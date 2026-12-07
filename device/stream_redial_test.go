package device

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// streamTestServer returns a Server configured for the tcp-out stream
// transport against a fake platform listener, plus the listener itself.
func streamTestServer(t *testing.T) (*Server, net.Listener) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	port := listener.Addr().(*net.TCPAddr).Port

	s := &Server{}
	s.cfg = Config{
		Enabled:            true,
		Transport:          "tcp-out",
		PlatformSIPAddress: "127.0.0.1",
		PlatformSIPPort:    port,
		DeviceID:           "34020000001320000001",
		SIPDomain:          "3402000000",
	}
	return s, listener
}

// streamRemoteKey returns the server's current stream connection key.
func streamRemoteKey(s *Server) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streamRemote
}

// waitFor polls cond every 10ms until it holds or the timeout expires.
func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// A replaced (old) stream connection's read loop exiting must NOT remove
// the replacement's entry from the connection table — the device would
// otherwise keep a perfectly good connection it cannot send on.
func TestStreamRedial_OldConnExitKeepsReplacement(t *testing.T) {
	s, listener := streamTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	accept := func() net.Conn {
		t.Helper()
		conn, err := listener.Accept()
		if err != nil {
			t.Fatalf("accept: %v", err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	// First connection.
	if err := s.dialStream(ctx); err != nil {
		t.Fatalf("dialStream: %v", err)
	}
	_ = accept()

	// Re-dial while the first connection's read loop is still running:
	// the replacement takes over the same remote key and the old
	// connection is closed — which makes its read loop exit and run its
	// deferred cleanup.
	if err := s.dialStream(ctx); err != nil {
		t.Fatalf("re-dial: %v", err)
	}
	platformSide2 := accept()

	remote := streamRemoteKey(s)
	if remote == "" {
		t.Fatal("streamRemote not recorded")
	}
	entry := func() (net.Conn, bool) {
		v, ok := s.tcpConns.Load(remote)
		if !ok {
			return nil, false
		}
		return v.(net.Conn), true
	}

	// Give the old read loop ample time to run its cleanup, then verify
	// the table entry survived AND still sends on the replacement.
	if !waitFor(2*time.Second, func() bool {
		_, ok := entry()
		return ok
	}) {
		t.Fatal("replacement connection missing from tcpConns")
	}
	// Poll for a window: the entry must never disappear while the old
	// read loop's deferred cleanup runs.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, ok := entry(); !ok {
			t.Fatal("old connection's read loop removed the replacement's table entry")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Sends route to the replacement: the fake platform must receive the
	// REGISTER on the SECOND connection.
	reg := BuildRegister("sip:3402000000@3402000000",
		"<sip:34020000001320000001@3402000000>", "<sip:34020000001320000001@3402000000>",
		"call-1", "1 REGISTER", "<sip:34020000001320000001@127.0.0.1:5060>", "")
	platformAddr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}
	if err := s.sendToPlatform(reg, platformAddr); err != nil {
		t.Fatalf("sendToPlatform after replacement: %v", err)
	}
	buf := make([]byte, 4096)
	_ = platformSide2.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := platformSide2.Read(buf)
	if err != nil {
		t.Fatalf("platform did not receive REGISTER on the replacement connection: %v", err)
	}
	if !strings.Contains(string(buf[:n]), "REGISTER") {
		t.Fatalf("expected REGISTER on the replacement connection, got:\n%s", buf[:n])
	}
}

// A failed send on the stream connection must drop the dead entry so the
// next registration cycle re-dials instead of erroring forever (the
// permanent-offline bug).
func TestStreamSendFailure_DropsEntryAndRedialHeals(t *testing.T) {
	s, listener := streamTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Install a dead connection as the registered stream entry: a pipe
	// whose peer is closed fails every write.
	deviceSide, platformSide := net.Pipe()
	remote := deviceSide.RemoteAddr().String()
	s.mu.Lock()
	s.streamRemote = remote
	s.mu.Unlock()
	s.tcpConns.Store(remote, deviceSide)
	_ = platformSide.Close() // peer gone: writes fail

	reg := BuildRegister("sip:3402000000@3402000000",
		"<sip:34020000001320000001@3402000000>", "<sip:34020000001320000001@3402000000>",
		"call-2", "1 REGISTER", "<sip:34020000001320000001@127.0.0.1:5060>", "")
	platformAddr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1}
	if err := s.sendToPlatform(reg, platformAddr); err == nil {
		t.Fatal("send on a dead connection must fail")
	}
	// The dead entry must be gone — this is what lets the next cycle heal.
	if _, ok := s.tcpConns.Load(remote); ok {
		t.Fatal("dead connection entry must be dropped after a failed send")
	}

	// The next registration cycle re-dials and the table repopulates.
	s.ensureStreamConn(ctx)
	platformConn, err := listener.Accept()
	if err != nil {
		t.Fatalf("accept re-dial: %v", err)
	}
	defer platformConn.Close()
	newRemote := streamRemoteKey(s)
	if newRemote == "" {
		t.Fatal("streamRemote not recorded after re-dial")
	}
	if _, ok := s.tcpConns.Load(newRemote); !ok {
		t.Fatal("re-dialed connection not registered in tcpConns")
	}
	// And sends work again.
	if err := s.sendToPlatform(reg, platformAddr); err != nil {
		t.Fatalf("sendToPlatform after heal: %v", err)
	}
	buf := make([]byte, 4096)
	_ = platformConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := platformConn.Read(buf); err != nil {
		t.Fatalf("platform did not receive REGISTER after heal: %v", err)
	}
}

// A failed re-dial (platform down) must leave the table empty so the NEXT
// registration cycle tries again — and succeeds once the platform is back.
func TestStreamRedial_FailureRetriedNextCycle(t *testing.T) {
	// Point the device at a port with nobody listening.
	s := &Server{}
	s.cfg = Config{
		Enabled:            true,
		Transport:          "tcp-out",
		PlatformSIPAddress: "127.0.0.1",
		DeviceID:           "34020000001320000001",
		SIPDomain:          "3402000000",
	}
	// Grab a free port, then release it so dials refuse.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()
	s.cfg.PlatformSIPPort = port

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Cycle 1: platform down — the re-dial fails quietly and the table
	// must stay empty (no stale entry to error on forever).
	s.ensureStreamConn(ctx)
	if remote := streamRemoteKey(s); remote != "" {
		if _, ok := s.tcpConns.Load(remote); ok {
			t.Fatal("failed re-dial must not leave a connection-table entry")
		}
	}

	// Platform comes back on the same port.
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("rebind platform port: %v", err)
	}
	defer listener.Close()

	// Cycle 2: the retry dials successfully.
	s.ensureStreamConn(ctx)
	platformConn, err := listener.Accept()
	if err != nil {
		t.Fatalf("accept retried dial: %v", err)
	}
	defer platformConn.Close()
	remote := streamRemoteKey(s)
	if remote == "" {
		t.Fatal("streamRemote not recorded after retried dial")
	}
	if _, ok := s.tcpConns.Load(remote); !ok {
		t.Fatal("retried dial did not register the connection")
	}
}

// Concurrent re-dial triggers (registration tick + keepalive failure) must
// converge on a single platform connection, never two.
func TestStreamRedial_ConcurrentTriggersDialOnce(t *testing.T) {
	s, listener := streamTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var accepts atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			go func() { // drain so the read loops stay quiet
				buf := make([]byte, 1024)
				for {
					if _, err := conn.Read(buf); err != nil {
						return
					}
				}
			}()
		}
	}()

	const triggers = 8
	var wg sync.WaitGroup
	for i := 0; i < triggers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.ensureStreamConn(ctx)
		}()
	}
	wg.Wait()

	if got := accepts.Load(); got != 1 {
		t.Fatalf("concurrent re-dials established %d connections, want exactly 1", got)
	}
	remote := streamRemoteKey(s)
	if remote == "" {
		t.Fatal("streamRemote not recorded")
	}
	if _, ok := s.tcpConns.Load(remote); !ok {
		t.Fatal("single dialed connection not registered")
	}
}
