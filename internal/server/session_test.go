package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// startTestServer starts a real server on ephemeral ports and returns it
// together with a stop function that cancels the server and waits for Start
// (and therefore Stop) to finish.
func startTestServer(t *testing.T) (*Server, func()) {
	t.Helper()
	srv := NewServer("localhost", 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	errChan := make(chan error, 1)
	go func() { errChan <- srv.Start(ctx) }()

	select {
	case <-srv.Ready():
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timeout waiting for server to be ready")
	}

	stop := func() {
		cancel()
		select {
		case err := <-errChan:
			if err != nil {
				t.Errorf("server shutdown error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("timeout waiting for server shutdown")
		}
	}
	return srv, stop
}

// registerControl opens a real control connection and registers the requested
// subdomain, returning the live conn and the server response.
func registerControl(t *testing.T, srv *Server, subdomain string) (net.Conn, protocol.TunnelResponse) {
	t.Helper()
	conn, err := net.Dial("tcp", srv.ControlAddr())
	if err != nil {
		t.Fatalf("failed to dial control plane: %v", err)
	}
	req := protocol.TunnelRequest{Type: protocol.TypeControl, Subdomain: subdomain}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		t.Fatalf("failed to send registration: %v", err)
	}
	var resp protocol.TunnelResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		t.Fatalf("failed to read registration response: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("registration failed: %s", resp.Error)
	}
	return conn, resp
}

// parkData opens a real data connection for the session and returns its client
// side so the test can act as the tunnel client.
func parkData(t *testing.T, srv *Server, resp protocol.TunnelResponse) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", srv.ControlAddr())
	if err != nil {
		t.Fatalf("failed to dial data plane: %v", err)
	}
	req := protocol.TunnelRequest{
		Type:          protocol.TypeData,
		Subdomain:     resp.Subdomain,
		SessionSecret: resp.SessionSecret,
	}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		t.Fatalf("failed to send data handshake: %v", err)
	}
	waitParked(t, srv, resp.Subdomain, 1)
	return conn
}

// waitParked waits until the server has queued want data sockets for subdomain.
func waitParked(t *testing.T, srv *Server, subdomain string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		val, ok := srv.tunnels.Load(subdomain)
		if ok {
			if n := len(val.(ClientConnection).dataConns); n >= want {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d parked data connections for %q", want, subdomain)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// publicGet performs a real public HTTP request for the subdomain.
func publicGet(t *testing.T, srv *Server, subdomain string) (*http.Response, string) {
	t.Helper()
	port := srv.publicListener.Addr().(*net.TCPAddr).Port
	url := "http://" + net.JoinHostPort("127.0.0.1", itoa(port))
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("failed to build request: %v", err)
	}
	req.Host = subdomain + ".localhost"

	client := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       5 * time.Second,
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("public request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(body)
}

// serveTunnelAnswer acts as the tunnel client: it reads one forwarded HTTP
// request from the parked data connection and writes a response back.
func serveTunnelAnswer(t *testing.T, tunnelConn net.Conn, body string) {
	t.Helper()
	buf := make([]byte, 4096)
	if _, err := tunnelConn.Read(buf); err != nil {
		t.Errorf("tunnel client failed to read forwarded request: %v", err)
		return
	}
	out := "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: " +
		itoa(len(body)) + "\r\n\r\n" + body
	if _, err := tunnelConn.Write([]byte(out)); err != nil {
		t.Errorf("tunnel client failed to write response: %v", err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}

// TestServer_Reconnect_TakeoverKeepsServing verifies end-to-end that a new
// session taking the subdomain over serves public requests, that the old
// session's data sockets are closed, and that the old session's late cleanup
// cannot evict the new session.
func TestServer_Reconnect_TakeoverKeepsServing(t *testing.T) {
	srv, stop := startTestServer(t)
	defer stop()

	// --- Session 1 registers "app" and parks a data connection.
	ctrl1, resp1 := registerControl(t, srv, "app")
	defer ctrl1.Close()
	data1 := parkData(t, srv, resp1)

	// Warm up: the first session must actually serve traffic.
	go serveTunnelAnswer(t, data1, "old-session")
	if resp, body := publicGet(t, srv, "app"); resp.StatusCode != http.StatusOK || body != "old-session" {
		t.Fatalf("session 1 not serving, got %d %q", resp.StatusCode, body)
	}

	// --- Session 2 reconnects with the same subdomain (takeover).
	ctrl2, resp2 := registerControl(t, srv, "app")
	defer ctrl2.Close()
	if resp2.SessionSecret == resp1.SessionSecret {
		t.Fatalf("expected a new session secret for the takeover")
	}

	// The old session's control connection must be closed by the takeover.
	_ = ctrl1.SetReadDeadline(time.Now().Add(2 * time.Second))
	one := make([]byte, 1)
	if _, err := ctrl1.Read(one); err == nil {
		t.Fatalf("expected old control connection to be closed after takeover")
	}

	// The old session's parked data connection must be closed, not reused.
	_ = data1.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := data1.Read(one); err == nil {
		t.Fatalf("expected old data connection to be closed after takeover")
	}

	// --- Session 2 parks its own data connection and serves traffic.
	data2 := parkData(t, srv, resp2)
	defer data2.Close()
	go serveTunnelAnswer(t, data2, "new-session")
	if resp, body := publicGet(t, srv, "app"); resp.StatusCode != http.StatusOK || body != "new-session" {
		t.Fatalf("new session not serving after takeover, got %d %q", resp.StatusCode, body)
	}

	// --- Old session's late cleanup (deferred in handleControlRegistration)
	// must not remove the new session from the routing table.
	val, ok := srv.tunnels.Load("app")
	if !ok {
		t.Fatalf("subdomain missing from routing table after takeover")
	}
	oldGen := val.(ClientConnection).generation
	srv.cleanupSession("app", oldGen-1) // simulate: stale generation cleanup

	if _, ok := srv.tunnels.Load("app"); !ok {
		t.Fatalf("stale cleanup removed the new session from routing table")
	}

	// And traffic must still work afterwards. A fresh data socket is used
	// because net/http closes the previous one after the hijacked response.
	data3 := parkData(t, srv, resp2)
	defer data3.Close()
	go serveTunnelAnswer(t, data3, "after-cleanup")
	if resp, body := publicGet(t, srv, "app"); resp.StatusCode != http.StatusOK || body != "after-cleanup" {
		t.Fatalf("routing broken after stale cleanup, got %d %q", resp.StatusCode, body)
	}
}

// TestServer_Shutdown_ClosesSessionsAndDataConns verifies that Stop tears down
// registered sessions and their queued data connections, and that the public
// listener stops accepting requests.
func TestServer_Shutdown_ClosesSessionsAndDataConns(t *testing.T) {
	srv, stop := startTestServer(t)

	ctrl, resp := registerControl(t, srv, "app")
	data1 := parkData(t, srv, resp)
	data2 := parkData(t, srv, resp)

	// Let the server actually park them.
	waitParked(t, srv, "app", 2)

	publicAddr := srv.publicListener.Addr().String()
	stop() // cancel + wait for Stop to complete

	// Sessions must be gone from the routing table.
	if _, ok := srv.tunnels.Load("app"); ok {
		t.Fatalf("session still registered after shutdown")
	}

	// Queued data connections must be closed.
	for i, c := range []net.Conn{data1, data2} {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Read(make([]byte, 1)); err == nil {
			t.Fatalf("data connection %d still open after shutdown", i)
		}
		_ = c.Close()
	}

	// The control connection must be closed.
	_ = ctrl.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := ctrl.Read(make([]byte, 1)); err == nil {
		t.Fatalf("control connection still open after shutdown")
	}
	_ = ctrl.Close()

	// The public listener must not accept new requests.
	if conn, err := net.DialTimeout("tcp", publicAddr, 200*time.Millisecond); err == nil {
		conn.Close()
		t.Fatalf("public listener still accepting connections after shutdown")
	}

	// Stop must be idempotent.
	if err := srv.Stop(); err != nil {
		t.Fatalf("second Stop returned error: %v", err)
	}
}

// TestServer_Takeover_ClosesInFlightDataConn verifies that takeover also
// terminates a data socket that is currently streaming a visitor request.
func TestServer_Takeover_ClosesInFlightDataConn(t *testing.T) {
	srv := NewServer("tunnel.example.com", 7890, 8080)

	dataClient, dataServer := net.Pipe()
	defer dataClient.Close()

	sub, secret, err := srv.registerSubdomain(dataServer, "app")
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}
	val, _ := srv.tunnels.Load(sub)
	old := val.(ClientConnection)
	old.dataConns <- dataServer

	// Simulate the proxy having popped the socket into an in-flight request.
	if !old.trackActiveData(dataServer) {
		t.Fatalf("failed to track in-flight data connection")
	}

	// New session takes the subdomain over.
	newClient, _ := net.Pipe()
	defer newClient.Close()
	_, newSecret, err := srv.registerSubdomain(newClient, "app")
	if err != nil {
		t.Fatalf("takeover failed: %v", err)
	}
	if secret == newSecret {
		t.Fatalf("expected a new secret")
	}

	// The in-flight socket must be closed by the takeover.
	done := make(chan error, 1)
	go func() {
		_, err := dataClient.Read(make([]byte, 1))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("expected in-flight data connection to be closed after takeover")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("in-flight data connection still open after takeover")
	}
}

// TestServer_Shutdown_RejectsInFlightRequest verifies ServeHTTP refuses to
// serve once shutdown has begun, even if a request was already accepted.
func TestServer_Shutdown_RejectsInFlightRequest(t *testing.T) {
	srv := NewServer("localhost", 0, 0)
	srv.stopping.Store(true)

	rec := httptest.ResponseRecorder{}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "alice.localhost"
	srv.ServeHTTP(&rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("got status %d, want 502 after shutdown", rec.Code)
	}
}
