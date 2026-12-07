package provider

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// fakeRelay is a minimal self-hosted server used to observe the client's
// session lifecycle: it answers control registrations, records every data
// socket per session secret, and can drop the control connection.
type fakeRelay struct {
	t  *testing.T
	ln net.Listener

	mu         sync.Mutex
	maxConns   int
	controls   []net.Conn
	secrets    []string
	activeData map[string]int // secret -> open data sockets
	allData    map[string][]net.Conn
	seenSecret []string
	closedData int
}

func newFakeRelay(t *testing.T, maxConns int) *fakeRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	r := &fakeRelay{
		t:          t,
		ln:         ln,
		maxConns:   maxConns,
		activeData: make(map[string]int),
		allData:    make(map[string][]net.Conn),
	}
	go r.accept()
	t.Cleanup(r.close)
	return r
}

func (r *fakeRelay) addr() string { return r.ln.Addr().String() }

func (r *fakeRelay) close() {
	_ = r.ln.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.controls {
		_ = c.Close()
	}
	for _, conns := range r.allData {
		for _, c := range conns {
			_ = c.Close()
		}
	}
	r.controls = nil
	r.allData = map[string][]net.Conn{}
}

func (r *fakeRelay) accept() {
	for {
		conn, err := r.ln.Accept()
		if err != nil {
			return
		}
		go r.handle(conn)
	}
}

func (r *fakeRelay) handle(conn net.Conn) {
	var req protocol.TunnelRequest
	if err := json.NewDecoder(conn).Decode(&req); err != nil {
		_ = conn.Close()
		return
	}

	switch req.Type {
	case protocol.TypeData:
		r.mu.Lock()
		r.seenSecret = append(r.seenSecret, req.SessionSecret)
		_, known := r.activeData[req.SessionSecret]
		if !known && !r.isCurrentLocked(req.SessionSecret) {
			r.mu.Unlock()
			_ = conn.Close() // stale generation
			return
		}
		r.activeData[req.SessionSecret]++
		r.allData[req.SessionSecret] = append(r.allData[req.SessionSecret], conn)
		r.mu.Unlock()

		// Hold the socket parked, counting it as closed when the client hangs up.
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
		r.mu.Lock()
		r.activeData[req.SessionSecret]--
		r.closedData++
		r.mu.Unlock()
		_ = conn.Close()

	default:
		secret := fmt.Sprintf("secret-%d", time.Now().UnixNano())
		_ = json.NewEncoder(conn).Encode(protocol.TunnelResponse{
			Subdomain:      "fake",
			PublicURL:      "http://fake.localhost",
			SessionSecret:  secret,
			MaxConnections: r.maxConns,
		})
		r.mu.Lock()
		r.controls = append(r.controls, conn)
		r.secrets = append(r.secrets, secret)
		r.activeData[secret] = 0
		r.mu.Unlock()

		// Watch until the client or the relay closes this control socket.
		buf := make([]byte, 512)
		for {
			if _, err := conn.Read(buf); err != nil {
				return
			}
		}
	}
}

func (r *fakeRelay) isCurrentLocked(secret string) bool {
	if len(r.secrets) == 0 {
		return true
	}
	return r.secrets[len(r.secrets)-1] == secret
}

// dropControl closes every control connection, simulating a server restart.
func (r *fakeRelay) dropControl() {
	r.mu.Lock()
	conns := r.controls
	r.controls = nil
	r.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (r *fakeRelay) snapshot() (sessions int, active map[string]int, seen []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	active = make(map[string]int, len(r.activeData))
	for k, v := range r.activeData {
		active[k] = v
	}
	return len(r.secrets), active, append([]string(nil), r.seenSecret...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSelfHosted_DataPoolMatchesLimit verifies the client opens exactly the
// number of data connections advertised by the server.
func TestSelfHosted_DataPoolMatchesLimit(t *testing.T) {
	relay := newFakeRelay(t, 4)
	p := NewSelfHosted(relay.addr(), "example")
	defer p.Close()

	if _, err := p.Connect(t.Context(), 3000); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	waitFor(t, "data pool to fill", func() bool {
		_, active, _ := relay.snapshot()
		return len(active) == 1 && totalConns(active) == 4
	})
}

func totalConns(active map[string]int) int {
	n := 0
	for _, v := range active {
		n += v
	}
	return n
}

// TestSelfHosted_CloseThenConnect_Reusable verifies a closed provider can be
// reconnected and gets a fresh, correctly sized pool.
func TestSelfHosted_CloseThenConnect_Reusable(t *testing.T) {
	relay := newFakeRelay(t, 3)
	p := NewSelfHosted(relay.addr(), "example")

	if _, err := p.Connect(t.Context(), 3000); err != nil {
		t.Fatalf("first Connect failed: %v", err)
	}
	waitFor(t, "first pool", func() bool {
		_, active, _ := relay.snapshot()
		return len(active) == 1 && totalConns(active) == 3
	})

	if err := p.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if p.IsConnected() {
		t.Fatalf("expected IsConnected false after Close")
	}
	// The old session's sockets must all be closed.
	waitFor(t, "old pool to drain", func() bool {
		_, active, _ := relay.snapshot()
		return totalConns(active) == 0
	})

	// Reconnect after Close must work and produce a new, full pool.
	if _, err := p.Connect(t.Context(), 3001); err != nil {
		t.Fatalf("second Connect after Close failed: %v", err)
	}
	defer p.Close()

	if !p.IsConnected() {
		t.Fatalf("expected IsConnected true after reconnect")
	}
	waitFor(t, "second pool", func() bool {
		sessions, active, _ := relay.snapshot()
		return sessions == 2 && active[lastSecret(relay)] == 3
	})
}

// TestSelfHosted_ReconnectWithoutClose_PoolNotMixed verifies that calling
// Connect again while a session is still live retires the old pool entirely:
// the old session's sockets are closed, no stale socket is fed into the new
// session, and the new pool is filled with the new session's credentials.
func TestSelfHosted_ReconnectWithoutClose_PoolNotMixed(t *testing.T) {
	relay := newFakeRelay(t, 3)
	p := NewSelfHosted(relay.addr(), "example")
	defer p.Close()

	if _, err := p.Connect(t.Context(), 3000); err != nil {
		t.Fatalf("first Connect failed: %v", err)
	}
	waitFor(t, "first pool", func() bool {
		_, active, _ := relay.snapshot()
		return len(active) == 1 && totalConns(active) == 3
	})
	oldSecret := lastSecret(relay)

	// Second Connect without Close: the old session must be retired first.
	if _, err := p.Connect(t.Context(), 3001); err != nil {
		t.Fatalf("second Connect failed: %v", err)
	}
	newSecret := lastSecret(relay)

	// New pool fills with the new secret while the old pool drains to zero.
	waitFor(t, "new pool to fill", func() bool {
		_, active, _ := relay.snapshot()
		return active[newSecret] == 3 && active[oldSecret] == 0
	})

	// Capture the dial log only once the new pool is settled; from now on the
	// client must be idle (the old pool is gone and all slots are parked).
	relay.mu.Lock()
	seenAtSwitch := append([]string(nil), relay.seenSecret...)
	relay.mu.Unlock()

	// No socket belonging to the old session may be dialed after the switch.
	time.Sleep(600 * time.Millisecond) // exceed the retry backoff
	_, active, seen := relay.snapshot()
	if len(seen) < len(seenAtSwitch) {
		t.Fatalf("dial log shrank unexpectedly")
	}
	for _, secret := range seen[len(seenAtSwitch):] {
		if secret != newSecret {
			t.Fatalf("stale session %q dialed into the new session", secret)
		}
	}
	if active[oldSecret] != 0 {
		t.Fatalf("old session still has %d open data connections", active[oldSecret])
	}
	if active[newSecret] != 3 {
		t.Fatalf("new session pool size = %d, want 3", active[newSecret])
	}
}

func lastSecret(r *fakeRelay) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.secrets) == 0 {
		return ""
	}
	return r.secrets[len(r.secrets)-1]
}

// TestSelfHosted_ControlDrop_StopsDialing verifies that after the control
// connection is lost the client stops reconnecting its data pool and retires
// the session.
func TestSelfHosted_ControlDrop_StopsDialing(t *testing.T) {
	relay := newFakeRelay(t, 2)
	p := NewSelfHosted(relay.addr(), "example")
	defer p.Close()

	if _, err := p.Connect(t.Context(), 3000); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	waitFor(t, "pool", func() bool {
		_, active, _ := relay.snapshot()
		return len(active) == 1 && totalConns(active) == 2
	})

	relay.dropControl()

	// The client must notice and mark itself disconnected.
	waitFor(t, "client to observe control loss", func() bool {
		return !p.IsConnected()
	})

	// Its data sockets must be closed and no new ones may be dialed.
	waitFor(t, "pool to drain after control loss", func() bool {
		_, active, _ := relay.snapshot()
		return totalConns(active) == 0
	})

	_, active, seen := relay.snapshot()
	ticks := totalConns(active)
	before := len(seen)
	time.Sleep(600 * time.Millisecond) // longer than the 500ms retry backoff
	_, active, seen = relay.snapshot()
	if totalConns(active) != ticks || len(seen) != before {
		t.Fatalf("client kept dialing data connections after control loss (ticks %d -> %d, dials %d -> %d)",
			ticks, totalConns(active), before, len(seen))
	}
}
