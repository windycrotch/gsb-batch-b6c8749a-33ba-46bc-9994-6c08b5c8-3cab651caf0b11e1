package test

/**
 * tcp_drain_test.go - end-to-end tests for backend slot reservation and
 * TCP server graceful drain.
 *
 * These tests exercise the real production entry points:
 *   tcp.Server.New/Start/Stop against real loopback TCP listeners and real
 *   echo backends, plus the stats surface exposed by stats.GetStats.
 *
 * Covered acceptance scenarios:
 *   - TestConcurrentConnectsDoNotExceedMaxConnections : A1/A3 concurrency cap
 *   - TestFallbackToOtherBackendAndRejectionCount     : fallback + reject count
 *   - TestDialFailureReleasesSlotAndRecovers          : A2 failure release+reuse
 *   - TestSingleConnectionProxyLifecycle              : A8 baseline
 *   - TestDrainGraceAllowsTrafficThenCloses           : A4 grace window + expiry
 *   - TestDrainTimeoutZeroClosesImmediately           : A5 grace == 0
 *   - TestRejectNewConnectionsDuringDrain             : A6 new conns rejected
 *   - TestDrainReleasesSlotsAndRestartUsable          : A7 release + restart
 */

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/server/tcp"
	"github.com/yyyar/gobetween/stats"
)

func init() {
	// Keep expected error logs (e.g. connection-refused during dial-failure
	// tests) from flooding test output; failures are asserted explicitly.
	logging.Configure("stderr", "error", "text")
}

/* ----- small helpers ----- */

var gbNameSeq atomic.Uint64

func gbName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, gbNameSeq.Add(1))
}

func gbStr(s string) *string { return &s }
func gbInt(i int) *int       { return &i }

// gbWait polls cond until it returns true or the timeout elapses.
func gbWait(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

// gbFreeAddr returns a loopback address that currently has no listener
// (a listener is created and immediately closed). Dialing it is refused.
func gbFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("free port close: %v", err)
	}
	return addr
}

// gbEchoBackend is a real TCP backend that echoes all received bytes.
type gbEchoBackend struct {
	ln       net.Listener
	addr     string
	accepted atomic.Int64
	active   atomic.Int64
}

// gbStartEcho starts an echo backend on an ephemeral port.
func gbStartEcho(t *testing.T) *gbEchoBackend {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo backend listen: %v", err)
	}
	b := &gbEchoBackend{ln: ln, addr: ln.Addr().String()}
	go b.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return b
}

// gbStartEchoOnAddr starts an echo backend bound to the given address
// (used to simulate a backend recovering on its original address).
func gbStartEchoOnAddr(t *testing.T, addr string) *gbEchoBackend {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("echo backend listen on %s: %v", addr, err)
	}
	b := &gbEchoBackend{ln: ln, addr: ln.Addr().String()}
	go b.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return b
}

func (b *gbEchoBackend) serve() {
	for {
		conn, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.accepted.Add(1)
		b.active.Add(1)
		go func(c net.Conn) {
			defer func() {
				b.active.Add(-1)
				_ = c.Close()
			}()
			// Echo: copy bytes from the connection back to itself.
			_, _ = io.Copy(c, c)
		}(conn)
	}
}

// gbStartServer builds and starts a tcp.Server with static discovery.
func gbStartServer(t *testing.T, name, bind string, staticList []string, drainTimeout, balance string, maxClientConns int) *tcp.Server {
	t.Helper()

	cfg := config.Server{
		Bind:     bind,
		Protocol: "tcp",
		Balance:  balance,
		ConnectionOptions: config.ConnectionOptions{
			MaxConnections:           gbInt(maxClientConns),
			ClientIdleTimeout:        gbStr("0"),
			BackendIdleTimeout:       gbStr("0"),
			BackendConnectionTimeout: gbStr("0"),
			DrainTimeout:             gbStr(drainTimeout),
		},
		Discovery: &config.DiscoveryConfig{
			Kind:                  "static",
			Interval:              "0",
			Timeout:               "0",
			StaticDiscoveryConfig: &config.StaticDiscoveryConfig{StaticList: staticList},
		},
		Healthcheck: &config.HealthcheckConfig{
			Kind:     "none",
			Interval: "0",
			Timeout:  "0",
			Fails:    1,
			Passes:   1,
		},
	}

	srv, err := tcp.New(name, cfg)
	if err != nil {
		t.Fatalf("tcp.New(%s): %v", name, err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start(%s): %v", name, err)
	}
	t.Cleanup(func() { srv.Stop() })

	// Wait for static discovery to deliver the backend(s).
	gbWait(t, 5*time.Second, "static backends discovered for "+name, func() bool {
		return len(srv.Backends()) == len(staticList)
	})

	return srv
}

func gbDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// gbEchoErr sends msg and expects the identical bytes echoed back.
func gbEchoErr(c net.Conn, msg string, timeout time.Duration) error {
	_ = c.SetDeadline(time.Now().Add(timeout))
	defer func() { _ = c.SetDeadline(time.Time{}) }()

	if _, err := c.Write([]byte(msg)); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(c, buf); err != nil {
		return fmt.Errorf("read echo: %w", err)
	}
	if string(buf) != msg {
		return fmt.Errorf("echo mismatch: got %q want %q", buf, msg)
	}
	return nil
}

// gbAssertClosed asserts that the peer has closed the connection within
// timeout: a Read must return an error (EOF, reset, ...), never data and
// never a deadline timeout (which would mean the connection hung open).
func gbAssertClosed(t *testing.T, c net.Conn, timeout time.Duration) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 1)
	n, err := c.Read(buf)
	if err == nil {
		t.Fatalf("expected connection to be closed, but read %d byte(s): %q", n, buf[:n])
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("connection was not closed within %s (read deadline exceeded)", timeout)
	}
}

// gbBackend returns the snapshot backend matching addr.
func gbBackend(srv *tcp.Server, addr string) (core.Backend, bool) {
	for _, b := range srv.Backends() {
		if b.Address() == addr {
			return b, true
		}
	}
	return core.Backend{}, false
}

// gbStatsRejected reads the rejected counter from the stats store.
func gbStatsRejected(t *testing.T, name string) uint64 {
	t.Helper()
	v := stats.GetStats(name)
	if v == nil {
		return 0
	}
	st, ok := v.(stats.Stats)
	if !ok {
		t.Fatalf("unexpected stats type %T", v)
	}
	return st.RejectedConnections
}

/* ----- A1 + A3: concurrent connects never exceed max_connections ----- */

func TestConcurrentConnectsDoNotExceedMaxConnections(t *testing.T) {
	fb := gbStartEcho(t)
	const maxConn = 2

	name := gbName("concurrent-cap")
	srv := gbStartServer(t, name, "127.0.0.1:0",
		[]string{fmt.Sprintf("%s max_connections=%d", fb.addr, maxConn)},
		"0", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	const n = 32
	var wg sync.WaitGroup
	var proxied, rejected atomic.Int64
	var winnersMu sync.Mutex
	var winners []net.Conn
	release := make(chan struct{})

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-release

			c, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
			if err != nil {
				rejected.Add(1)
				return
			}

			// A connection that wins a slot is proxied and echoes; a
			// rejected one is closed before any data path.
			if err := gbEchoErr(c, fmt.Sprintf("ping-%02d", i), 5*time.Second); err != nil {
				_ = c.Close()
				rejected.Add(1)
				return
			}

			proxied.Add(1)
			winnersMu.Lock()
			winners = append(winners, c)
			winnersMu.Unlock()
		}(i)
	}
	close(release)
	wg.Wait()

	defer func() {
		winnersMu.Lock()
		for _, c := range winners {
			_ = c.Close()
		}
		winnersMu.Unlock()
	}()

	if got := proxied.Load(); got != maxConn {
		t.Fatalf("proxied connections = %d, want exactly %d (slots)", got, maxConn)
	}
	if got := rejected.Load(); got != n-maxConn {
		t.Fatalf("rejected connections = %d, want %d", got, n-maxConn)
	}

	// The observable server-side rejection counter must reflect the rejections.
	gbWait(t, 3*time.Second, "server rejected counter", func() bool {
		return srv.RejectedConnections() == uint64(n-maxConn)
	})
	gbWait(t, 3*time.Second, "stats rejected counter", func() bool {
		return gbStatsRejected(t, name) == uint64(n-maxConn)
	})

	// The real backend must have accepted exactly the capped number of
	// connections (no overshoot during the concurrent dial window).
	gbWait(t, 3*time.Second, "backend accepted exactly cap", func() bool {
		return fb.accepted.Load() == int64(maxConn)
	})
	time.Sleep(200 * time.Millisecond) // let any late dial accounting settle
	if got := fb.accepted.Load(); got > int64(maxConn) {
		t.Fatalf("backend accepted %d connections, exceeding max_connections=%d", got, maxConn)
	}

	// Accounting settles with all slots active and no dangling reservation.
	gbWait(t, 3*time.Second, "backend counters active=max reserved=0", func() bool {
		b, ok := gbBackend(srv, fb.addr)
		return ok && b.Stats.ActiveConnections == uint(maxConn) && b.Stats.ReservedConnections == 0
	})
}

/* ----- fallback to another available backend + rejection count ----- */

func TestFallbackToOtherBackendAndRejectionCount(t *testing.T) {
	fbA := gbStartEcho(t)
	fbB := gbStartEcho(t)

	name := gbName("fallback")
	srv := gbStartServer(t, name, "127.0.0.1:0",
		[]string{
			fmt.Sprintf("%s max_connections=1", fbA.addr),
			fmt.Sprintf("%s max_connections=1", fbB.addr),
		},
		"0", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	const n = 6
	var wg sync.WaitGroup
	var proxied, rejected atomic.Int64
	var winnersMu sync.Mutex
	var winners []net.Conn
	release := make(chan struct{})

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-release
			c, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
			if err != nil {
				rejected.Add(1)
				return
			}
			if err := gbEchoErr(c, fmt.Sprintf("m%d", i), 5*time.Second); err != nil {
				_ = c.Close()
				rejected.Add(1)
				return
			}
			proxied.Add(1)
			winnersMu.Lock()
			winners = append(winners, c)
			winnersMu.Unlock()
		}(i)
	}
	close(release)
	wg.Wait()

	defer func() {
		winnersMu.Lock()
		for _, c := range winners {
			_ = c.Close()
		}
		winnersMu.Unlock()
	}()

	// Each backend has one slot; the first two elections spread across the
	// two backends (fallback after the first one is reserved/full); the
	// remaining four are rejected only when BOTH are exhausted.
	if got := proxied.Load(); got != 2 {
		t.Fatalf("proxied = %d, want 2", got)
	}
	if got := rejected.Load(); got != 4 {
		t.Fatalf("rejected = %d, want 4", got)
	}

	gbWait(t, 3*time.Second, "rejection count via server API", func() bool {
		return srv.RejectedConnections() == 4
	})
	gbWait(t, 3*time.Second, "rejection count via stats", func() bool {
		return gbStatsRejected(t, name) == 4
	})
	gbWait(t, 3*time.Second, "each backend served exactly one connection", func() bool {
		return fbA.accepted.Load() == 1 && fbB.accepted.Load() == 1
	})
	if fbA.accepted.Load() > 1 || fbB.accepted.Load() > 1 {
		t.Fatalf("a backend exceeded its cap: A=%d B=%d", fbA.accepted.Load(), fbB.accepted.Load())
	}
}

/* ----- A2: dial failure releases the slot; recovered backend is reusable ----- */

func TestDialFailureReleasesSlotAndRecovers(t *testing.T) {
	deadAddr := gbFreeAddr(t) // nothing listening -> Dial refused

	name := gbName("dial-fail")
	srv := gbStartServer(t, name, "127.0.0.1:0",
		[]string{fmt.Sprintf("%s max_connections=1", deadAddr)},
		"0", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	// First client: election reserves the only slot, dial fails, the slot
	// must be released and the client connection closed (not hung).
	c1 := gbDial(t, proxyAddr)
	gbAssertClosed(t, c1, 5*time.Second)
	_ = c1.Close()

	gbWait(t, 5*time.Second, "reservation released after dial failure", func() bool {
		b, ok := gbBackend(srv, deadAddr)
		return ok &&
			b.Stats.ReservedConnections == 0 &&
			b.Stats.ActiveConnections == 0 &&
			b.Stats.RefusedConnections >= 1
	})

	// Backend recovers on the same address. The released slot must allow a
	// new connection to be elected and proxied successfully.
	rec := gbStartEchoOnAddr(t, deadAddr)

	c2 := gbDial(t, proxyAddr)
	if err := gbEchoErr(c2, "recovered", 5*time.Second); err != nil {
		t.Fatalf("proxy to recovered backend failed (slot was not reusable): %v", err)
	}

	gbWait(t, 3*time.Second, "recovered backend active=1", func() bool {
		b, ok := gbBackend(srv, deadAddr)
		return ok && b.Stats.ActiveConnections == 1 && b.Stats.ReservedConnections == 0
	})
	if rec.accepted.Load() != 1 {
		t.Fatalf("recovered backend accepted %d connections, want 1", rec.accepted.Load())
	}

	_ = c2.Close()
	gbWait(t, 5*time.Second, "slot released after successful connection ends", func() bool {
		b, ok := gbBackend(srv, deadAddr)
		return ok && b.Stats.ActiveConnections == 0 && b.Stats.ReservedConnections == 0
	})
}

/* ----- A8: ordinary single-connection proxy works and counts return to zero ----- */

func TestSingleConnectionProxyLifecycle(t *testing.T) {
	fb := gbStartEcho(t)

	name := gbName("baseline")
	srv := gbStartServer(t, name, "127.0.0.1:0", []string{fb.addr}, "0", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	c := gbDial(t, proxyAddr)
	for _, msg := range []string{"hello", "world", "after-stop-style"} {
		if err := gbEchoErr(c, msg, 5*time.Second); err != nil {
			t.Fatalf("echo %q failed: %v", msg, err)
		}
	}

	gbWait(t, 3*time.Second, "active connection counted while open", func() bool {
		b, ok := gbBackend(srv, fb.addr)
		return ok && b.Stats.ActiveConnections == 1 && b.Stats.ReservedConnections == 0
	})

	_ = c.Close()

	gbWait(t, 5*time.Second, "active count returns to zero after close", func() bool {
		b, ok := gbBackend(srv, fb.addr)
		return ok && b.Stats.ActiveConnections == 0 && b.Stats.ReservedConnections == 0
	})
	gbWait(t, 5*time.Second, "backend observed close", func() bool {
		return fb.active.Load() == 0
	})
}

/* ----- A4: grace period allows traffic, expiry force-closes and Stop returns ----- */

func TestDrainGraceAllowsTrafficThenCloses(t *testing.T) {
	fb := gbStartEcho(t)

	name := gbName("drain-grace")
	srv := gbStartServer(t, name, "127.0.0.1:0", []string{fb.addr}, "1200ms", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	c := gbDial(t, proxyAddr)
	if err := gbEchoErr(c, "before-stop", 5*time.Second); err != nil {
		t.Fatalf("initial echo failed: %v", err)
	}

	stopDone := make(chan struct{})
	stopStart := time.Now()
	go func() {
		srv.Stop()
		close(stopDone)
	}()

	// Give the drain transition a moment to complete.
	time.Sleep(250 * time.Millisecond)

	// Stop must still be in the grace window (the long-lived connection has
	// not ended naturally).
	select {
	case <-stopDone:
		t.Fatalf("Stop returned after %v, before the 1200ms grace elapsed", time.Since(stopStart))
	default:
	}

	// During the grace window the existing forwarded connection must still
	// relay data normally.
	if err := gbEchoErr(c, "during-grace", 4*time.Second); err != nil {
		t.Fatalf("traffic during grace period failed: %v", err)
	}

	// Stop must return once the grace deadline forces the connection closed.
	select {
	case <-stopDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not return after grace period expired")
	}
	if elapsed := time.Since(stopStart); elapsed < 800*time.Millisecond {
		t.Fatalf("Stop returned too quickly (%v); grace period was 1200ms", elapsed)
	}

	// The client sees the connection closed (normal FIN or reset, not a hang).
	gbAssertClosed(t, c, 3*time.Second)
	_ = c.Close()

	// Forced close must release the backend slot together with the connection.
	gbWait(t, 5*time.Second, "slot released when grace force-closes", func() bool {
		b, ok := gbBackend(srv, fb.addr)
		return ok && b.Stats.ActiveConnections == 0 && b.Stats.ReservedConnections == 0
	})
	gbWait(t, 5*time.Second, "backend connection closed by drain", func() bool {
		return fb.active.Load() == 0
	})

	// After Stop the listener is closed: a fresh dial is refused at TCP level
	// (or accepted-and-closed in a race, never hung).
	if nc, err := net.DialTimeout("tcp", proxyAddr, time.Second); err == nil {
		gbAssertClosed(t, nc, 2*time.Second)
		_ = nc.Close()
	}
}

/* ----- A5: drain_timeout = 0 closes everything immediately ----- */

func TestDrainTimeoutZeroClosesImmediately(t *testing.T) {
	fb := gbStartEcho(t)

	name := gbName("drain-zero")
	srv := gbStartServer(t, name, "127.0.0.1:0", []string{fb.addr}, "0", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	c := gbDial(t, proxyAddr)
	if err := gbEchoErr(c, "immediate", 5*time.Second); err != nil {
		t.Fatalf("initial echo failed: %v", err)
	}

	stopDone := make(chan struct{})
	stopStart := time.Now()
	go func() {
		srv.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		if d := time.Since(stopStart); d > 3*time.Second {
			t.Fatalf("Stop with drain_timeout=0 took %v, expected immediate", d)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Stop with drain_timeout=0 hung")
	}

	gbAssertClosed(t, c, 3*time.Second)
	_ = c.Close()

	gbWait(t, 5*time.Second, "slots released after immediate close", func() bool {
		b, ok := gbBackend(srv, fb.addr)
		return ok && b.Stats.ActiveConnections == 0 && b.Stats.ReservedConnections == 0
	})
	gbWait(t, 5*time.Second, "backend connection closed immediately", func() bool {
		return fb.active.Load() == 0
	})
}

/* ----- A6: connections arriving during drain are rejected, not hung ----- */

func TestRejectNewConnectionsDuringDrain(t *testing.T) {
	fb := gbStartEcho(t)

	name := gbName("drain-new")
	srv := gbStartServer(t, name, "127.0.0.1:0", []string{fb.addr}, "2s", "roundrobin", 0)
	proxyAddr := srv.ListenerAddr().String()

	// A long-lived session keeps the drain waiting for the grace window.
	holder := gbDial(t, proxyAddr)
	if err := gbEchoErr(holder, "hold", 5*time.Second); err != nil {
		t.Fatalf("holder echo failed: %v", err)
	}

	stopDone := make(chan struct{})
	go func() {
		srv.Stop()
		close(stopDone)
	}()

	// Let the drain transition close the listener.
	time.Sleep(150 * time.Millisecond)

	var wg sync.WaitGroup
	var hung atomic.Int64
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nc, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
			if err != nil {
				return // listener closed: rejected at TCP level
			}
			// If accepted despite the drain, the server must close it fast.
			_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
			buf := make([]byte, 1)
			_, readErr := nc.Read(buf)
			var netErr net.Error
			if errors.As(readErr, &netErr) && netErr.Timeout() {
				hung.Add(1) // connection left hanging
			}
			_ = nc.Close()
		}()
	}
	wg.Wait()

	if hung.Load() > 0 {
		t.Fatalf("%d new connection(s) hung during drain instead of being rejected", hung.Load())
	}

	// End the holder naturally so the drain completes via its early-exit
	// path (the 2s grace would otherwise force-close it).
	_ = holder.Close()

	select {
	case <-stopDone:
	case <-time.After(8 * time.Second):
		t.Fatal("Stop did not return after holder ended")
	}
}

/* ----- A7: force-close releases slots; a restarted server can use backend ----- */

func TestDrainReleasesSlotsAndRestartUsable(t *testing.T) {
	fb := gbStartEcho(t)
	staticLine := fmt.Sprintf("%s max_connections=1", fb.addr)

	// First server: one slot occupied by a long-lived connection; stop with
	// a short grace so the deadline force-closes it and releases the slot.
	name1 := gbName("restart-old")
	srv1 := gbStartServer(t, name1, "127.0.0.1:0", []string{staticLine}, "500ms", "roundrobin", 0)
	proxy1 := srv1.ListenerAddr().String()

	c1 := gbDial(t, proxy1)
	if err := gbEchoErr(c1, "old-server", 5*time.Second); err != nil {
		t.Fatalf("echo on srv1 failed: %v", err)
	}
	gbWait(t, 3*time.Second, "srv1 slot occupied", func() bool {
		b, ok := gbBackend(srv1, fb.addr)
		return ok && b.Stats.ActiveConnections == 1
	})

	srv1.Stop()

	gbWait(t, 5*time.Second, "srv1 released slot after drain force-close", func() bool {
		b, ok := gbBackend(srv1, fb.addr)
		return ok && b.Stats.ActiveConnections == 0 && b.Stats.ReservedConnections == 0
	})
	_ = c1.Close()

	// Simulate service restart: a brand-new Server instance with the same
	// backend and same max_connections must elect and proxy successfully.
	name2 := gbName("restart-new")
	srv2 := gbStartServer(t, name2, "127.0.0.1:0", []string{staticLine}, "0", "roundrobin", 0)
	proxy2 := srv2.ListenerAddr().String()

	c2 := gbDial(t, proxy2)
	if err := gbEchoErr(c2, "new-server", 5*time.Second); err != nil {
		t.Fatalf("echo on restarted srv2 failed (backend quota leaked?): %v", err)
	}
	gbWait(t, 3*time.Second, "srv2 slot occupied after restart", func() bool {
		b, ok := gbBackend(srv2, fb.addr)
		return ok && b.Stats.ActiveConnections == 1 && b.Stats.ReservedConnections == 0
	})
	_ = c2.Close()
}
