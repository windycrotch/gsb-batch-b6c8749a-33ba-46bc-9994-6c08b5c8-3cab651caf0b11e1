// SPDX-FileCopyrightText: 2026 Paulo Almeida <almeidapaulopt@gmail.com>
// SPDX-License-Identifier: MIT

package proxymanager

// Lifecycle hardening acceptance tests (task: container churn with frequent
// proxy create/destroy interleaving).
//
// These tests are the locally self-made reproduction sample for the
// acceptance criteria in the lifecycle hardening task. They exercise, with
// in-package instrumented doubles and real loopback listeners:
//
//	A. Ordered destruction — the teardown sequence MUST be
//	   listener-stop -> TLS cache stop -> DNS/TLS domain cleanup -> metrics
//	   cleanup, and every phase must run exactly once even when destruction
//	   is requested repeatedly / concurrently with replacement.
//	B. Event-stream finality — after a proxy's terminal Stopped event, no
//	   later status update for that proxy may reach status subscribers
//	   (late port/provider goroutine unwinds must be suppressed).
//	C. Shutdown convergence — StopAllProxies must wait for an in-flight
//	   create (including the synchronously-built provider resource) to
//	   finish and release its resources before returning; creates that
//	   start after shutdown begins fail.
//	D. Traffic during destruction — real HTTP/HTTPS requests in flight while
//	   removeProxy runs are either served or rejected/disconnected; they
//	   must never reach a stopped TLS certificate cache, and the metric
//	   final values must match the surviving proxy set.
//	E. Concurrent same-host replacement + shutdown stress under -race.
//
// Run the whole sample with:
//
//	go test -race -count=1 -v -run TestAcceptanceLifecycle ./internal/proxymanager/
//
// or via `make test/lifecycle` / `scripts/repro-lifecycle.sh`.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/almeidapaulopt/tsdproxy/internal/core/metrics"
	"github.com/almeidapaulopt/tsdproxy/internal/dnsproviders"
	"github.com/almeidapaulopt/tsdproxy/internal/model"
	"github.com/almeidapaulopt/tsdproxy/internal/proxyproviders"
	"github.com/almeidapaulopt/tsdproxy/internal/tlsproviders"
)

// -----------------------------------------------------------------------------
// Ordering recorder and instrumented doubles
// -----------------------------------------------------------------------------

// accOrderRecorder records the global phase order observed by the doubles.
// Every marker append takes the same mutex, so the recorded slice is a total
// order of phase events across goroutines.
type accOrderRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *accOrderRecorder) record(step string) {
	r.mu.Lock()
	r.events = append(r.events, step)
	r.mu.Unlock()
}

func (r *accOrderRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// accOrderPortHandler is a portHandler that marks listener/handler close.
type accOrderPortHandler struct {
	rec        *accOrderRecorder
	closeCalls atomic.Int64
}

func (h *accOrderPortHandler) startWithListener(_ net.Listener) error { return nil }
func (h *accOrderPortHandler) close() error {
	h.closeCalls.Add(1)
	h.rec.record("port-close")
	return nil
}

// accOrderDNS is a DNS provider that records domain-record deletion.
type accOrderDNS struct {
	rec         *accOrderRecorder
	deleteCalls atomic.Int64
}

var _ dnsproviders.Provider = (*accOrderDNS)(nil)

func (d *accOrderDNS) Name() string { return "acc-order-dns" }
func (d *accOrderDNS) CreateRecord(_ context.Context, _ string, _ string, _ string) error {
	return nil
}
func (d *accOrderDNS) DeleteRecord(_ context.Context, _ string, _ string) error {
	d.deleteCalls.Add(1)
	d.rec.record("dns-delete")
	return nil
}
func (d *accOrderDNS) ValidateRecord(_ context.Context, _ string, _ string, _ string) (bool, error) {
	return true, nil
}

// accOrderTLS is a TLS provider that records per-domain cleanup and cache
// close (the optional tlsproviders.Closer phase).
type accOrderTLS struct {
	mockTLSProvider
	rec          *accOrderRecorder
	cert         tls.Certificate
	closeCalls   atomic.Int64
	cleanupCalls atomic.Int64
	certGets     atomic.Int64
}

var (
	_ tlsproviders.Provider = (*accOrderTLS)(nil)
	_ tlsproviders.Closer   = (*accOrderTLS)(nil)
)

func (t *accOrderTLS) Name() string { return "acc-order-tls" }

func (t *accOrderTLS) GetCertificate(context.Context, string) (tls.Certificate, error) {
	t.certGets.Add(1)
	t.rec.record("cert-get")
	if t.cert.PrivateKey != nil {
		return t.cert, nil
	}
	return tls.Certificate{}, nil
}

func (t *accOrderTLS) Cleanup(context.Context, string) error {
	t.cleanupCalls.Add(1)
	t.rec.record("tls-domain-cleanup")
	return nil
}

func (t *accOrderTLS) Close() error {
	t.closeCalls.Add(1)
	t.rec.record("tls-cache-close")
	return nil
}

// accOrderProxy wraps the package mock proxy interface and records provider
// close (the data-plane shutdown marker after port handlers).
type accOrderProxy struct {
	*mockProxyInterface
	rec *accOrderRecorder
}

func (p *accOrderProxy) Close() error {
	p.rec.record("provider-close")
	return p.mockProxyInterface.Close()
}

// accRawProxy adds the optional RawTCPListener capability backed by a real
// loopback listener, for the custom-TLS listener path.
type accRawProxy struct {
	*mockProxyInterface
	rawLn net.Listener
}

var _ proxyproviders.RawTCPListener = (*accRawProxy)(nil)

func (p *accRawProxy) GetRawTCPListener(string) (net.Listener, error) {
	return p.rawLn, nil
}

// -----------------------------------------------------------------------------
// Factories and metric inspection helpers
// -----------------------------------------------------------------------------

func newAcceptancePM(t *testing.T) (*ProxyManager, *metrics.Metrics, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	pm := newConcurrentTestPM(t)
	pm.metrics = m
	return pm, m, reg
}

func newAcceptanceProxySkeleton(hostname, targetID string, m *metrics.Metrics, pp proxyproviders.ProxyInterface) *Proxy {
	ctx, cancel := context.WithCancel(context.Background())
	return &Proxy{
		log:           zerolog.Nop(),
		Config:        &model.Config{Hostname: hostname, TargetID: targetID, HealthCheckEnabled: false},
		ctx:           ctx,
		cancel:        cancel,
		providerProxy: pp,
		ports:         make(map[string]portHandler),
		metrics:       m,
		statusHistory: make([]StatusTransition, 0, maxStatusHistory),
	}
}

func insertAcceptanceProxy(pm *ProxyManager, p *Proxy) {
	pm.proxyMu.Lock()
	pm.Proxies[p.Config.Hostname] = p
	pm.targetIndex[p.Config.TargetID] = p.Config.Hostname
	pm.proxyMu.Unlock()
}

func gatherGauge(t *testing.T, reg *prometheus.Registry, family string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == family {
			require.NotEmpty(t, mf.Metric, "metric family %s has no samples", family)
			return mf.Metric[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric family %s not registered", family)
	return 0
}

func assertNoProxySeries(t *testing.T, reg *prometheus.Registry, proxy string) {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		for _, metric := range mf.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "proxy" && label.GetValue() == proxy {
					t.Errorf("metric family %s still carries a series for destroyed proxy %q",
						mf.GetName(), proxy)
				}
			}
		}
	}
}

func eventSequenceFor(events []model.ProxyEvent, hostname string) []model.ProxyStatus {
	var out []model.ProxyStatus
	for _, e := range events {
		if e.ID == hostname {
			out = append(out, e.Status)
		}
	}
	return out
}

// -----------------------------------------------------------------------------
// A. Strict teardown phase ordering + single execution
// -----------------------------------------------------------------------------

// TestAcceptanceLifecycle_TeardownPhaseOrder verifies the mandated close
// order: listeners/ports -> provider listener -> TLS cache -> TLS domain
// cleanup -> DNS record deletion. Metrics are verified separately by final
// state in the idempotency test.
func TestAcceptanceLifecycle_TeardownPhaseOrder(t *testing.T) {
	t.Parallel()

	pm, m, _ := newAcceptancePM(t)
	rec := &accOrderRecorder{}

	dns := &accOrderDNS{rec: rec}
	tls := &accOrderTLS{
		mockTLSProvider: mockTLSProvider{name: "acc-tls"},
		rec:             rec,
	}
	prov := &accOrderProxy{mockProxyInterface: newMockProxyInterface(), rec: rec}
	portH := &accOrderPortHandler{rec: rec}

	p := newAcceptanceProxySkeleton("order-host", "t-order", m, prov)
	p.Config.Domain = "order.example.com"
	p.ports["1"] = portH
	p.SetDNSAndTLSProviders(dns, tls)
	insertAcceptanceProxy(pm, p)

	pm.removeProxy("order-host")

	want := []string{
		"port-close",         // port handlers stop accepting / drain
		"provider-close",     // proxy provider (tsnet/listener owner) closed
		"tls-cache-close",    // cert cache / background TLS resources stopped
		"tls-domain-cleanup", // per-domain TLS state cleaned
		"dns-delete",         // DNS record removed last among domain resources
	}
	got := rec.snapshot()
	require.Equal(t, want, got,
		"teardown phase order violated:\n got=%v\nwant=%v", got, want)

	require.Equal(t, int64(1), portH.closeCalls.Load(), "port handler closed exactly once")
	require.Equal(t, int64(1), prov.closeCallCount.Load(), "provider Close invoked exactly once")
	require.Equal(t, int64(1), tls.closeCalls.Load(), "TLS cache closed exactly once")
	require.Equal(t, int64(1), tls.cleanupCalls.Load(), "TLS domain cleanup ran exactly once")
	require.Equal(t, int64(1), dns.deleteCalls.Load(), "DNS record deleted exactly once")
}

// -----------------------------------------------------------------------------
// B. No status events after a destroyed proxy's terminal transition
// -----------------------------------------------------------------------------

// TestAcceptanceLifecycle_DestroyedProxyEmitsNoLaterEvents proves the
// subscription stream terminates with Stopped for a destroyed proxy even when
// a background goroutine (port serve unwind / provider event) reports a late
// status after teardown.
func TestAcceptanceLifecycle_DestroyedProxyEmitsNoLaterEvents(t *testing.T) {
	t.Parallel()

	pm, m, _ := newAcceptancePM(t)
	subCh, cancelSub := pm.SubscribeStatusEvents()
	defer cancelSub()

	var (
		eventsMu sync.Mutex
		events   []model.ProxyEvent
	)
	collectorDone := make(chan struct{})
	go func() {
		defer close(collectorDone)
		for ev := range subCh {
			eventsMu.Lock()
			events = append(events, ev)
			eventsMu.Unlock()
		}
	}()

	prov := newMockProxyInterface()
	p := newAcceptanceProxySkeleton("evt-host", "t-evt", m, prov)
	p.onUpdate = func(ev model.ProxyEvent) { pm.broadcastStatusEvents(ev) }
	insertAcceptanceProxy(pm, p)

	pm.removeProxy("evt-host")

	// Wait for the terminal Stopped event to reach the collector.
	require.Eventually(t, func() bool {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		seq := eventSequenceFor(events, "evt-host")
		return len(seq) > 0 && seq[len(seq)-1] == model.ProxyStatusStopped
	}, time.Second, 5*time.Millisecond)

	// Simulate a late status update from a goroutine that unwound after the
	// proxy was destroyed (e.g. the port Serve loop reporting an error).
	p.setStatus(model.ProxyStatusError)
	time.Sleep(150 * time.Millisecond)

	eventsMu.Lock()
	seq := eventSequenceFor(events, "evt-host")
	eventsMu.Unlock()

	require.NotEmpty(t, seq)
	require.Equal(t, model.ProxyStatusStopped, seq[len(seq)-1],
		"post-destroy status update leaked into subscriber stream: sequence=%v", seq)
	for i, st := range seq {
		if st == model.ProxyStatusStopped {
			for _, later := range seq[i+1:] {
				t.Fatalf("event after terminal Stopped: %v (full sequence=%v)", later, seq)
			}
		}
	}

	cancelSub()
	<-collectorDone
}

// -----------------------------------------------------------------------------
// C. Repeated destruction is a no-op for resources and metrics
// -----------------------------------------------------------------------------

// TestAcceptanceLifecycle_RepeatedDestroy_Idempotent calls the removal path
// twice and then the low-level teardown directly for the same pointer. Every
// external resource must be released once, counts must not move, and the
// metric registry must match the empty proxy set.
func TestAcceptanceLifecycle_RepeatedDestroy_Idempotent(t *testing.T) {
	t.Parallel()

	pm, m, reg := newAcceptancePM(t)
	rec := &accOrderRecorder{}
	dns := &accOrderDNS{rec: rec}
	tls := &accOrderTLS{mockTLSProvider: mockTLSProvider{name: "acc-tls"}, rec: rec}
	prov := &accOrderProxy{mockProxyInterface: newMockProxyInterface(), rec: rec}
	portH := &accOrderPortHandler{rec: rec}

	p := newAcceptanceProxySkeleton("dup-host", "t-dup", m, prov)
	p.Config.Domain = "dup.example.com"
	p.ports["1"] = portH
	p.SetDNSAndTLSProviders(dns, tls)

	// Simulate a proxy that was serving with active connection gauges.
	m.SetProxyUp("dup-host", 1)
	m.SetConnectionsActive("dup-host", "1", 3)
	m.SetProxyCount(1)
	insertAcceptanceProxy(pm, p)

	pm.removeProxy("dup-host")
	pm.removeProxy("dup-host") // map entry already gone — must be a silent no-op
	pm.teardownProxy(p)        // direct duplicate teardown of the same pointer

	require.Equal(t, int64(1), dns.deleteCalls.Load(), "DNS record deleted more than once")
	require.Equal(t, int64(1), tls.cleanupCalls.Load(), "TLS cleanup ran more than once")
	require.Equal(t, int64(1), tls.closeCalls.Load(), "TLS cache closed more than once")
	require.Equal(t, int64(1), portH.closeCalls.Load(), "port handler closed more than once")
	require.Equal(t, int64(1), prov.closeCallCount.Load(), "provider Close called more than once")

	require.Equal(t, float64(0), gatherGauge(t, reg, "tsdproxy_proxies"),
		"proxy count gauge must reconcile to the empty map")
	assertNoProxySeries(t, reg, "dup-host")
}

// -----------------------------------------------------------------------------
// D. StopAllProxies converges an in-flight create that built resources
// -----------------------------------------------------------------------------

// TestAcceptanceLifecycle_StopAllWaitsInFlightCreate deterministically blocks
// a create inside ProxyProvider.NewProxy (after the manager passed its
// shutdown checks and built the provider factory call). StopAllProxies must
// not return until that create has failed against the stopping flag and its
// freshly built provider has been released.
func TestAcceptanceLifecycle_StopAllWaitsInFlightCreate(t *testing.T) {
	t.Parallel()

	pm, _, _ := newAcceptancePM(t)

	gateReached := make(chan struct{})
	gateContinue := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-gateContinue:
		default:
			close(gateContinue)
		}
	})

	blockingProv := &mockProxyProvider{
		beforeNewProxy: func() {
			select {
			case <-gateReached:
			default:
				close(gateReached)
			}
			<-gateContinue
		},
	}
	pm.ProxyProviders["default"] = blockingProv

	cfg := newTestProxyConfig("conv-host", "conv-target")
	createErr := make(chan error, 1)
	go func() {
		createErr <- pm.restartProxyLocked("conv-host", cfg)
	}()

	select {
	case <-gateReached:
	case <-time.After(2 * time.Second):
		t.Fatal("create never reached NewProxy gate")
	}

	stopDone := make(chan struct{})
	go func() {
		pm.StopAllProxies()
		close(stopDone)
	}()

	// StopAll must wait for the in-flight create/destroy convergence.
	select {
	case <-stopDone:
		t.Fatal("StopAllProxies returned while a create was still in flight")
	case <-time.After(200 * time.Millisecond):
	}

	// Release the blocked create. Register must observe stopping and fail,
	// and the built provider must be closed by the failure release path.
	close(gateContinue)

	select {
	case <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("StopAllProxies did not converge after the create was released")
	}

	select {
	case err := <-createErr:
		require.Error(t, err, "create after shutdown began must fail")
	default:
		t.Fatal("create goroutine did not finish")
	}

	_, exists := pm.GetProxy("conv-host")
	require.False(t, exists, "failed create must not remain registered")

	blockingProv.mu.Lock()
	ifaces := append([]*mockProxyInterface(nil), blockingProv.ifaces...)
	blockingProv.mu.Unlock()
	require.Len(t, ifaces, 1, "exactly one provider resource was built")
	require.Eventually(t, func() bool {
		return ifaces[0].closeCallCount.Load() >= 1
	}, time.Second, 10*time.Millisecond,
		"built provider resource was not released after shutdown-time create failure")
}

// TestAcceptanceLifecycle_CreateAfterShutdownFails verifies the gate for
// creates started after StopAllProxies has begun.
func TestAcceptanceLifecycle_CreateAfterShutdownFails(t *testing.T) {
	t.Parallel()

	pm, _, _ := newAcceptancePM(t)
	pm.StopAllProxies()

	cfg := newTestProxyConfig("after-shutdown", "after-target")
	_, err := pm.newProxy("after-shutdown", cfg)
	require.Error(t, err)

	_, exists := pm.GetProxy("after-shutdown")
	require.False(t, exists)
}

// -----------------------------------------------------------------------------
// E. Real traffic during destruction (HTTP and custom-TLS)
// -----------------------------------------------------------------------------

// startAcceptanceBackend runs a loopback HTTP backend that delays each
// response slightly so requests overlap teardown.
func startAcceptanceBackend(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if delay > 0 {
			time.Sleep(delay)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "backend-ok")
	}))
}

func acceptancePortConfig(t *testing.T, backendURL string, proto string) model.PortConfig {
	t.Helper()
	u, err := url.Parse(backendURL)
	require.NoError(t, err)
	pc := model.PortConfig{ProxyProtocol: proto}
	pc.AddTarget(u)
	return pc
}

// TestAcceptanceLifecycle_HTTPTrafficDuringDestroy drives concurrent real
// HTTP requests through a Proxy's port handler while removeProxy runs the
// ordered teardown. Completed requests must be 200; racing requests may be
// refused/reset. After return the front listener is closed and metrics are
// gone.
func TestAcceptanceLifecycle_HTTPTrafficDuringDestroy(t *testing.T) {
	t.Parallel()

	pm, m, reg := newAcceptancePM(t)
	backend := startAcceptanceBackend(t, 15*time.Millisecond)
	t.Cleanup(backend.Close)

	frontLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = frontLn.Close() })

	pp := newMockProxyInterface()
	p := newAcceptanceProxySkeleton("http-traffic", "t-http", m, pp)
	p.Config.Ports = map[string]model.PortConfig{
		"1": acceptancePortConfig(t, backend.URL, model.ProtoHTTP),
	}
	p.initPorts()
	p.startPort("1", frontLn)
	insertAcceptanceProxy(pm, p)

	baseURL := "http://" + frontLn.Addr().String()

	// Warm up until the serving loop accepts requests.
	require.Eventually(t, func() bool {
		resp, err := http.Get(baseURL + "/warmup")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond)

	const workers = 8
	var wg sync.WaitGroup
	outcomes := make(chan string, workers*64)
	stop := make(chan struct{})
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: 3 * time.Second}
			for {
				select {
				case <-stop:
					return
				default:
				}
				resp, err := client.Get(baseURL + "/")
				if err != nil {
					outcomes <- "transport-error"
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					outcomes <- "200"
				} else {
					outcomes <- fmt.Sprintf("status-%d", resp.StatusCode)
				}
			}
		}()
	}

	// Let the load ramp, then destroy mid-traffic.
	time.Sleep(100 * time.Millisecond)
	pm.removeProxy("http-traffic")
	close(stop)
	wg.Wait()
	close(outcomes)

	var ok, transportErr, badStatus int
	for outcome := range outcomes {
		switch outcome {
		case "200":
			ok++
		case "transport-error":
			transportErr++
		default:
			badStatus++
			t.Errorf("request during destruction returned unexpected outcome %s", outcome)
		}
	}
	t.Logf("HTTP mid-destroy outcomes: 200=%d transport-errors=%d bad-status=%d", ok, transportErr, badStatus)
	require.Greater(t, ok, 0, "expected some requests to be served before/during shutdown")
	require.Equal(t, 0, badStatus, "no request may surface a proxy error status during ordered teardown")

	// Listener must be closed after destruction.
	dialer := net.Dialer{Timeout: 200 * time.Millisecond}
	_, err = dialer.Dial("tcp", frontLn.Addr().String())
	require.Error(t, err, "front listener should be closed after destroy")

	require.Equal(t, float64(0), gatherGauge(t, reg, "tsdproxy_proxies"))
	assertNoProxySeries(t, reg, "http-traffic")
}

// generateAcceptanceCert builds a self-signed cert (Leaf left nil to mirror
// certmagic's lazy parse) for the custom-TLS handshake test.
func generateAcceptanceCert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: "tls-acceptance.example.com"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
}

// TestAcceptanceLifecycle_TLSTrafficDuringDestroyNeverHitsStoppedCache drives
// real HTTPS handshakes through the custom-domain TLS listener while
// destroying. The phase recorder proves every certificate lookup is ordered
// before the TLS cache Close; clients see 200 or transport disconnects.
func TestAcceptanceLifecycle_TLSTrafficDuringDestroyNeverHitsStoppedCache(t *testing.T) {
	t.Parallel()

	pm, m, _ := newAcceptancePM(t)
	backend := startAcceptanceBackend(t, 10*time.Millisecond)
	t.Cleanup(backend.Close)

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawLn.Close() })

	rec := &accOrderRecorder{}
	tlsProv := &accOrderTLS{
		mockTLSProvider: mockTLSProvider{name: "acc-tls"},
		rec:             rec,
		cert:            generateAcceptanceCert(t),
	}
	rawProv := &accRawProxy{mockProxyInterface: newMockProxyInterface(), rawLn: rawLn}

	p := newAcceptanceProxySkeleton("tls-traffic", "t-tls", m, rawProv)
	p.Config.Domain = "tls-acceptance.example.com"
	p.Config.Ports = map[string]model.PortConfig{
		"1": acceptancePortConfig(t, backend.URL, model.ProtoHTTPS),
	}
	p.SetDNSAndTLSProviders(nil, tlsProv)
	p.setTLSStatus(tlsproviders.TLSStatusActive)
	p.initPorts()

	pc := p.Config.Ports["1"]
	tlsLn, err := p.getListenerForPort("1", pc)
	require.NoError(t, err)
	p.startPort("1", tlsLn)
	insertAcceptanceProxy(pm, p)

	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true}, //nolint:gosec // test self-signed cert
		},
	}
	baseURL := "https://" + rawLn.Addr().String()

	// Warm up a handshake so the cert cache path is exercised.
	require.Eventually(t, func() bool {
		resp, err := client.Get(baseURL + "/warmup")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond)
	require.Greater(t, tlsProv.certGets.Load(), int64(0), "expected at least one certificate lookup")

	const workers = 6
	var wg sync.WaitGroup
	var okCount, errCount atomic.Int64
	stop := make(chan struct{})
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				resp, err := client.Get(baseURL + "/")
				if err != nil {
					errCount.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					okCount.Add(1)
				}
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	pm.removeProxy("tls-traffic")
	close(stop)
	wg.Wait()

	t.Logf("TLS mid-destroy outcomes: 200=%d transport-errors=%d cert-lookups=%d",
		okCount.Load(), errCount.Load(), tlsProv.certGets.Load())
	require.Greater(t, okCount.Load(), int64(0))

	// Structural ordering: every cert-get marker must precede tls-cache-close.
	seq := rec.snapshot()
	cacheClosePos, lastCertGetPos := -1, -1
	for i, step := range seq {
		switch step {
		case "tls-cache-close":
			if cacheClosePos == -1 {
				cacheClosePos = i
			}
		case "cert-get":
			lastCertGetPos = i
		}
	}
	require.NotEqual(t, -1, cacheClosePos, "TLS cache Close phase missing")
	require.NotEqual(t, -1, lastCertGetPos, "cert lookup phase missing")
	require.Less(t, lastCertGetPos, cacheClosePos,
		"a certificate lookup happened after the TLS cache was stopped — requests could hit a dead cache")
}

// -----------------------------------------------------------------------------
// F. Concurrent same-host replacement + overall shutdown stress
// -----------------------------------------------------------------------------

// TestAcceptanceLifecycle_ConcurrentReplaceAndShutdown fans out same-hostname
// replacements while StopAllProxies runs, then verifies the map is empty,
// the proxy-count gauge is zero, and every provider resource ever built was
// closed. Designed to run under -race.
func TestAcceptanceLifecycle_ConcurrentReplaceAndShutdown(t *testing.T) {
	t.Parallel()

	pm, _, reg := newAcceptancePM(t)

	subCh, cancelSub := pm.SubscribeStatusEvents()
	defer cancelSub()
	collectorDone := make(chan struct{})
	go func() {
		defer close(collectorDone)
		for range subCh {
			// Events are only consumed to exercise the broadcast path under
			// concurrency; finality is asserted deterministically elsewhere.
		}
	}()

	prov := pm.ProxyProviders["default"].(*mockProxyProvider)

	// Initial generation so shutdown has a live proxy.
	require.NoError(t, pm.restartProxyLocked("chaos-host", newTestProxyConfig("chaos-host", "chaos-init")))

	const workers = 4
	const perWorker = 8
	barrier := make(chan struct{})
	var replaceWg sync.WaitGroup
	for w := range workers {
		replaceWg.Add(1)
		go func(w int) {
			defer replaceWg.Done()
			<-barrier
			for i := range perWorker {
				cfg := newTestProxyConfig("chaos-host", fmt.Sprintf("chaos-%d-%d", w, i))
				_ = pm.restartProxyLocked("chaos-host", cfg)
			}
		}(w)
	}

	shutdownDone := make(chan struct{})
	go func() {
		<-barrier
		time.Sleep(20 * time.Millisecond)
		pm.StopAllProxies()
		close(shutdownDone)
	}()

	close(barrier)
	replaceWg.Wait()
	<-shutdownDone

	cancelSub()
	<-collectorDone

	pm.proxyMu.RLock()
	proxyCount := len(pm.Proxies)
	pm.proxyMu.RUnlock()
	require.Equal(t, 0, proxyCount, "all proxies must be gone after concurrent replace+shutdown")
	require.Equal(t, float64(0), gatherGauge(t, reg, "tsdproxy_proxies"))
	assertNoProxySeries(t, reg, "chaos-host")

	prov.mu.Lock()
	ifaces := append([]*mockProxyInterface(nil), prov.ifaces...)
	prov.mu.Unlock()
	require.NotEmpty(t, ifaces, "expected provider instances to be built")
	for i, mp := range ifaces {
		require.Eventually(t, func() bool {
			return mp.closeCallCount.Load() >= 1
		}, time.Second, 10*time.Millisecond, "provider instance %d was never closed", i)
	}
}
