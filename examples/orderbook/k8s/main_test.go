// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/examples/internal/demo"
	"github.com/hmdsefi/tenure/examples/internal/fencedb"
	"github.com/hmdsefi/tenure/examples/internal/orderbook"
	"github.com/hmdsefi/tenure/routehttp"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestParseEnv(t *testing.T) {
	good := map[string]string{
		"POD_NAME": "orderbook-0", "POD_IP": "10.1.2.3", "SLOTS": "3", "JOURNAL_URL": "http://journalsvc:8080",
	}
	cfg, err := parseEnv(envOf(good), "tenure-orderbook\n")
	if err != nil {
		t.Fatalf("parseEnv: %v", err)
	}
	if cfg.podName != "orderbook-0" || cfg.slots != 3 || cfg.namespace != "tenure-orderbook" ||
		cfg.addr() != "10.1.2.3:8080" || cfg.journal != "http://journalsvc:8080" {
		t.Errorf("parseEnv = %+v", cfg)
	}

	without := func(k string) map[string]string {
		m := map[string]string{}
		for key, v := range good {
			if key != k {
				m[key] = v
			}
		}
		return m
	}
	with := func(k, v string) map[string]string {
		m := without(k)
		m[k] = v
		return m
	}
	cases := []struct {
		name string
		env  map[string]string
		ns   string
		want string
	}{
		{"no pod name", without("POD_NAME"), "ns", "POD_NAME"},
		{"no pod ip", without("POD_IP"), "ns", "POD_IP"},
		{"bad pod ip", with("POD_IP", "host"), "ns", "POD_IP"},
		{"no journal", without("JOURNAL_URL"), "ns", "JOURNAL_URL"},
		{"no namespace", good, " \n", "namespace"},
		{"bad slots", with("SLOTS", "three"), "ns", "SLOTS"},
		{"negative slots", with("SLOTS", "-1"), "ns", "SLOTS"},
	}
	for _, c := range cases {
		if _, err := parseEnv(envOf(c.env), c.ns); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want one naming %q", c.name, err, c.want)
		}
	}
	if c, err := parseEnv(envOf(without("SLOTS")), "ns"); err != nil || c.slots != 0 {
		t.Errorf("no SLOTS: %+v, %v; want 0 slots", c, err)
	}
}

func TestRunWithoutNamespace(t *testing.T) {
	readFile := func(string) ([]byte, error) { return nil, os.ErrNotExist }
	if err := run(t.Context(), envOf(nil), readFile); err == nil || !strings.Contains(err.Error(), "namespace") {
		t.Errorf("run without the namespace file: %v", err)
	}
}

// TestServe runs the pod against a fake Kubernetes API and a journal service in process: it
// becomes ready, takes an order, journals it, and stops on its context.
func TestServe(t *testing.T) {
	svc := httptest.NewServer(orderbook.NewJournalHandler(fencedb.New()))
	t.Cleanup(svc.Close)

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	cfg := config{podName: "orderbook-0", podIP: "127.0.0.1", slots: 1, journal: svc.URL, namespace: "tenure-orderbook"}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg, fake.NewClientset(), ln) }()

	get := func(path string) int {
		resp, err := http.Get(base + path)
		if err != nil {
			return 0
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	deadline := time.Now().Add(20 * time.Second)
	for get("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("/healthz never answered 200")
		}
		time.Sleep(20 * time.Millisecond)
	}

	for {
		resp, err := http.Post(base+orderbook.OrdersPath, "application/json",
			strings.NewReader(`{"id":"o1","market":"mkt-00","side":"buy","price":100,"qty":1}`))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/orders never answered 200, last %d", resp.StatusCode)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// The pod relays its view to routers.
	resp, err := http.Get(base + viewPath)
	if err != nil {
		t.Fatal(err)
	}
	var view struct {
		Members []struct {
			ID   string `json:"id"`
			Addr string `json:"addr"`
		} `json:"members"`
		Slots int `json:"slots"`
	}
	err = json.NewDecoder(resp.Body).Decode(&view)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") == "" {
		t.Fatalf("GET %s: %d, ETag %q, %v", viewPath, resp.StatusCode, resp.Header.Get("ETag"), err)
	}
	if len(view.Members) != 1 || view.Members[0].ID != "orderbook-0" || view.Members[0].Addr != "127.0.0.1:8080" || view.Slots != 1 {
		t.Errorf("GET %s = %+v, want orderbook-0 at 127.0.0.1:8080 with 1 slot", viewPath, view)
	}

	all, err := orderbook.NewHTTPJournal(svc.URL, nil).All(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, lines := range all {
		n += len(lines)
	}
	if n != 1 {
		t.Errorf("the journal has %d lines, want 1", n)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve returned %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not return after its context ended")
	}
}

// TestFrontStarting: until the node has started, every path answers 503 with Tenure-Unprocessed,
// since nothing served the request, so a Router's Transport may send it again; then /healthz
// answers 200 and the rest goes to the node's handler.
func TestFrontStarting(t *testing.T) {
	var node atomic.Pointer[http.Handler]
	var stopping atomic.Bool
	h := front(&node, &stopping)
	for _, path := range []string{"/healthz", orderbook.OrdersPath} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader("{}")))
		if rec.Code != http.StatusServiceUnavailable || rec.Header().Get(routehttp.UnprocessedHeader) != "1" || rec.Header().Get("Retry-After") != "1" {
			t.Errorf("%s while starting: %d, header %v; want 503 with Retry-After 1 and %s 1",
				path, rec.Code, rec.Header(), routehttp.UnprocessedHeader)
		}
	}
	var started http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	node.Store(&started)
	for path, want := range map[string]int{"/healthz": http.StatusOK, orderbook.OrdersPath: http.StatusTeapot} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if rec.Code != want {
			t.Errorf("%s once started: %d, want %d", path, rec.Code, want)
		}
	}
}

// TestStopFitsTerminationGrace checks that the drain, the close and the shutdown of the HTTP
// server fit in the terminationGracePeriodSeconds of the orderbook's manifest.
func TestStopFitsTerminationGrace(t *testing.T) {
	raw, err := os.ReadFile("deploy/orderbook.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^\s*terminationGracePeriodSeconds:\s*(\d+)\s*$`).FindSubmatch(raw)
	if m == nil {
		t.Fatal("deploy/orderbook.yaml has no terminationGracePeriodSeconds")
	}
	grace, _ := strconv.Atoi(string(m[1]))
	if stop := drainTimeout + closeTimeout + shutdownTimeout; stop >= time.Duration(grace)*time.Second {
		t.Errorf("the stop takes up to %v, the pod's grace is %d s", stop, grace)
	}
}

// TestStopKeepsIdleConnections checks that the stop leaves a client's idle kept-alive connection
// open while the node drains, and for a while after it is closed: an order the client sends on it
// then gets an answer, which says Connection: close, instead of finding the connection closed
// under it with no answer at all.
func TestStopKeepsIdleConnections(t *testing.T) {
	svc := httptest.NewServer(orderbook.NewJournalHandler(fencedb.New()))
	t.Cleanup(svc.Close)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{podName: "orderbook-0", podIP: "127.0.0.1", slots: 1, journal: svc.URL, namespace: "tenure-orderbook"}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The drain waits for release, so the test acts while the node drains; stopped closes once
	// the node is closed.
	draining, release, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	done := make(chan error, 1)
	go func() {
		done <- serveStopping(ctx, cfg, fake.NewClientset(), ln, func(n *tenure.Node) {
			close(draining)
			<-release
			stopNode(n)
			close(stopped)
		})
	}()

	// send writes a request on conn and reads its answer: its status, and whether it closes the
	// connection.
	send := func(conn net.Conn, rd *bufio.Reader, method, body string) (int, bool, error) {
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+ln.Addr().String()+orderbook.OrdersPath, strings.NewReader(body))
		if err != nil {
			return 0, false, err
		}
		if body == "" {
			req.URL.Path = "/healthz"
		} else {
			req.Header.Set("Content-Type", "application/json")
		}
		if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return 0, false, err
		}
		if err := req.Write(conn); err != nil {
			return 0, false, err
		}
		resp, err := http.ReadResponse(rd, req)
		if err != nil {
			return 0, false, err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Close, nil
	}
	// keepAlive opens a connection and leaves it idle after one answer that keeps it alive.
	var d net.Dialer
	keepAlive := func() (net.Conn, *bufio.Reader) {
		conn, err := d.DialContext(t.Context(), "tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		rd := bufio.NewReader(conn)
		status, closes, err := send(conn, rd, http.MethodGet, "")
		if err != nil || status != http.StatusOK || closes {
			t.Fatalf("GET /healthz before the stop = %d, closes %v, %v; want 200 keeping the connection alive", status, closes, err)
		}
		return conn, rd
	}
	conn, err := d.DialContext(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	rd := bufio.NewReader(conn)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		status, closes, err := send(conn, rd, http.MethodGet, "")
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		if closes {
			t.Fatal("GET /healthz before the stop closed the connection, want it kept alive")
		}
		if status == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("/healthz never answered 200")
		}
	}

	// The connection is idle now, and so is a second one. Stop the pod, as SIGTERM does, and send
	// an order on the first while the node drains, and one on the second once it is closed.
	late, lateRd := keepAlive()
	cancel()
	select {
	case <-draining:
	case <-time.After(10 * time.Second):
		t.Fatal("the stop did not start the drain")
	}
	status, closes, err := send(conn, rd, http.MethodPost, `{"id":"o1","market":"mkt-00","side":"buy","price":100,"qty":1}`)
	if err != nil {
		t.Fatalf("an order on an idle connection while the node drains: %v, want an answer", err)
	}
	if !closes {
		t.Errorf("the answer while the node drains (%d) keeps the connection alive, want Connection: close", status)
	}

	once.Do(func() { close(release) })
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the node did not close")
	}
	status, closes, err = send(late, lateRd, http.MethodPost, `{"id":"o2","market":"mkt-00","side":"buy","price":100,"qty":1}`)
	if err != nil {
		t.Fatalf("an order on an idle connection once the node is closed: %v, want an answer", err)
	}
	if status != http.StatusServiceUnavailable || !closes {
		t.Errorf("the answer once the node is closed: %d, closes %v; want 503 with Connection: close", status, closes)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve returned %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not return after its context ended")
	}
}

// TestClientIdleShorterThanLinger checks that the demo client, which the orderbook's client pods
// send through, closes its idle connections before a stopping pod shuts down its HTTP server and
// closes the ones left idle: demo.IdleConnTimeout is shorter than lingerTimeout.
func TestClientIdleShorterThanLinger(t *testing.T) {
	if demo.IdleConnTimeout >= lingerTimeout {
		t.Errorf("demo.IdleConnTimeout %v, lingerTimeout %v: want the client's idle timeout shorter", demo.IdleConnTimeout, lingerTimeout)
	}
}
