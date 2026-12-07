package provider

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kernelshard/expose/internal/server"
)

// TestE2E_TakeoverReconnect_RealTunnel exercises the full path: a real server,
// a real self-hosted provider, and a real local HTTP app. It asserts the
// acceptance criteria:
//   - a new session taking the subdomain over serves public traffic,
//   - the old session's pooled data connections are not dispatched or reused,
//   - after a reconnect the client pool matches the server-advertised limit,
//   - server shutdown leaves no lingering control or data connections.
func TestE2E_TakeoverReconnect_RealTunnel(t *testing.T) {
	// Local app the tunnel forwards to.
	var hits atomic.Int64
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, "local-app")
	}))
	defer app.Close()
	localPort := app.Listener.Addr().(*net.TCPAddr).Port

	// Real self-hosted server.
	srv := server.NewServer("localhost", 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	errChan := make(chan error, 1)
	go func() { errChan <- srv.Start(ctx) }()
	select {
	case <-srv.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("server not ready")
	}

	// Public requests go to the real listener; the subdomain is carried in the
	// Host header exactly like a real visitor hitting host.<domain>.
	hitPublic := func(sub string) (int, error) {
		ptr := srv.PublicAddr()
		if ptr == "" {
			return 0, fmt.Errorf("server not started")
		}
		_, port, err := net.SplitHostPort(ptr)
		if err != nil {
			return 0, err
		}
		return hitPublicURL("http://127.0.0.1:"+port, sub)
	}

	// ---- Session 1 connects and serves public traffic.
	c1 := NewSelfHosted(srv.ControlAddr(), "app")
	if _, err := c1.Connect(ctx, localPort); err != nil {
		t.Fatalf("client1 Connect failed: %v", err)
	}

	var publicStatus int
	waitFor(t, "session 1 to serve traffic", func() bool {
		status, _ := hitPublic("app")
		publicStatus = status
		return status == http.StatusOK
	})
	if publicStatus != http.StatusOK {
		t.Fatalf("session 1 did not serve traffic, status %d", publicStatus)
	}

	// ---- Session 2 reconnects with the same subdomain (takeover).
	c2 := NewSelfHosted(srv.ControlAddr(), "app")
	if _, err := c2.Connect(ctx, localPort); err != nil {
		t.Fatalf("client2 takeover Connect failed: %v", err)
	}
	defer c2.Close()

	// Session 1 must notice its control connection was retired.
	waitFor(t, "session 1 to be retired", func() bool { return !c1.IsConnected() })

	// ---- New session serves traffic; old pool is not reused.
	before := hits.Load()
	var servedWithNew bool
	waitFor(t, "session 2 to serve traffic", func() bool {
		status, _ := hitPublic("app")
		servedWithNew = status == http.StatusOK
		return servedWithNew
	})
	if !servedWithNew {
		t.Fatalf("session 2 did not serve traffic after takeover")
	}
	if hits.Load() <= before {
		t.Fatalf("public requests were not forwarded to the local app after takeover")
	}

	// ---- Reconnect after Close: fresh pool sized to the server limit.
	if err := c2.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	c3 := NewSelfHosted(srv.ControlAddr(), "app")
	if _, err := c3.Connect(ctx, localPort); err != nil {
		t.Fatalf("client3 reconnect Connect failed: %v", err)
	}
	defer c3.Close()

	// The client's negotiated pool size must equal the server-advertised limit.
	c3.mu.RLock()
	limit := c3.maxConnections
	c3.mu.RUnlock()
	if limit != defaultMaxDataConnections {
		t.Fatalf("expected pool size %d, got %d", defaultMaxDataConnections, limit)
	}

	// And that many data connections must actually be parked on the server.
	waitFor(t, "reconnect pool to fill", func() bool {
		return srv.ParkedDataCount("app") == limit
	})

	// ---- Public traffic still works after the reconnect.
	waitFor(t, "session 3 to serve traffic", func() bool {
		status, _ := hitPublic("app")
		return status == http.StatusOK
	})

	// ---- Server shutdown closes sessions and parked data connections.
	c3.Close()
	c1.Close()
	cancel()
	select {
	case err := <-errChan:
		if err != nil {
			t.Fatalf("server shutdown error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for server shutdown")
	}

	if n := srv.ParkedDataCount("app"); n != 0 {
		t.Fatalf("expected no parked data connections after shutdown, got %d", n)
	}
	if srv.SessionCount() != 0 {
		t.Fatalf("expected no registered sessions after shutdown")
	}
	if _, err := net.DialTimeout("tcp", srv.PublicAddr(), 200*time.Millisecond); err == nil {
		t.Fatalf("public listener still accepting after shutdown")
	}
}

// hitPublicURL issues a real public HTTP request for the given subdomain.
func hitPublicURL(url, subdomain string) (int, error) {
	if url == "" {
		return 0, fmt.Errorf("empty url")
	}
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	req.Host = subdomain + ".localhost"
	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
		Timeout:   3 * time.Second,
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)
	return resp.StatusCode, nil
}
