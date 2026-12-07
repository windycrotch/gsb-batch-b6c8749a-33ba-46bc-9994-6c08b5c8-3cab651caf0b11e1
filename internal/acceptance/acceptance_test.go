// Package acceptance_test drives the real HTTP entrypoints (chunked ingest,
// commit, /metrics and /api/v1/status) through the production Chi router and
// Prometheus handler using httptest. It is a standalone external test package so
// it cannot collide with test helpers added next to the server package.
package acceptance_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/woozymasta/metricz-exporter/internal/config"
	"github.com/woozymasta/metricz-exporter/internal/server"
	"github.com/woozymasta/metricz-exporter/internal/storage"
)

// pubStatus mirrors server.publicStatusData for JSON decoding in tests.
type pubStatus struct {
	Values map[string]float64             `json:"values"`
	Labels map[string]map[string][]string `json:"labels"`
}

type acceptanceEnv struct {
	t      *testing.T
	base   string
	store  *storage.Storage
	cfg    *config.Config
	client *http.Client
	cancel context.CancelFunc
}

func newAcceptanceEnv(t *testing.T, staleMinAge, txnTTL, cacheTTL, gcInterval time.Duration) *acceptanceEnv {
	t.Helper()

	cfg := &config.Config{}
	cfg.App.Ingest.MaxBodySize = 4 << 20
	cfg.App.Ingest.TransactionTTL = config.Duration(txnTTL)
	cfg.App.Public.Enabled = true
	cfg.App.Public.PublicCacheTTL = config.Duration(cacheTTL)
	cfg.App.Stale.StaleMultiplier = 0 // threshold is governed by MinStaleAge in tests
	cfg.App.Stale.MinStaleAge = config.Duration(staleMinAge)
	cfg.PublicExport.Values = []string{"dayz_metricz_status"}
	cfg.PublicExport.Labels = []string{"dayz_metricz_status"}

	store := storage.New(64 << 20)
	handler := server.NewHandler(store, cfg)

	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		handler.RegisterPublicRoutes(r)
		r.Group(handler.RegisterPrivateRoutes)
	})

	registry := prometheus.NewRegistry()
	registry.MustRegister(storage.NewExporter(store, cfg.App.Stale))
	r.Get("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP)

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	if gcInterval > 0 {
		go store.StartGarbageCollector(ctx, gcInterval)
		t.Cleanup(cancel)
	}

	return &acceptanceEnv{
		t:      t,
		base:   srv.URL,
		store:  store,
		cfg:    cfg,
		client: &http.Client{Timeout: 15 * time.Second},
		cancel: cancel,
	}
}

func (e *acceptanceEnv) chunkURL(instance, txn string, seq int) string {
	return fmt.Sprintf("%s/api/v1/ingest/%s/%s/%d", e.base, instance, txn, seq)
}

func (e *acceptanceEnv) commitURL(instance, txn string) string {
	return fmt.Sprintf("%s/api/v1/commit/%s/%s", e.base, instance, txn)
}

func (e *acceptanceEnv) statusURL(instance string) string {
	return fmt.Sprintf("%s/api/v1/status/%s", e.base, instance)
}

func statusSample(instance, world string, value float64) []byte {
	return []byte(fmt.Sprintf(
		"# TYPE dayz_metricz_status gauge\ndayz_metricz_status{instance_id=%q,world=%q} %g\n",
		instance, world, value,
	))
}

func (e *acceptanceEnv) post(url string, body []byte) *http.Response {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(http.MethodPost, url, rd)
	if err != nil {
		e.t.Fatalf("new request %s: %v", url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "text/plain")
	}
	resp, err := e.client.Do(req)
	if err != nil {
		e.t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

func (e *acceptanceEnv) postExpectStatus(url string, body []byte, want int) string {
	e.t.Helper()
	resp := e.post(url, body)
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		e.t.Fatalf("POST %s: status=%d want %d body=%q", url, resp.StatusCode, want, string(raw))
	}
	return string(raw)
}

func (e *acceptanceEnv) getRaw(url string) (int, http.Header, string) {
	e.t.Helper()
	resp, err := e.client.Get(url)
	if err != nil {
		e.t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Clone(), string(raw)
}

func (e *acceptanceEnv) getStatus(instance string) (pubStatus, http.Header) {
	e.t.Helper()
	status, headers, raw := e.getRaw(e.statusURL(instance))
	if status != http.StatusOK {
		e.t.Fatalf("GET status/%s -> %d body=%s", instance, status, raw)
	}
	var ps pubStatus
	if err := json.Unmarshal([]byte(raw), &ps); err != nil {
		e.t.Fatalf("decode status JSON %q: %v", raw, err)
	}
	return ps, headers
}

func (e *acceptanceEnv) getMetrics() string {
	e.t.Helper()
	status, _, raw := e.getRaw(e.base + "/metrics")
	if status != http.StatusOK {
		e.t.Fatalf("GET /metrics -> %d", status)
	}
	return raw
}

// statusMetricValue extracts the dayz_metricz_status sample for an instance from
// Prometheus text exposition.
func statusMetricValue(metricsText, instance string) (float64, bool) {
	needle := fmt.Sprintf(`instance_id=%q`, instance)
	for _, line := range strings.Split(metricsText, "\n") {
		if !strings.HasPrefix(line, "dayz_metricz_status{") || !strings.Contains(line, needle) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		return v, true
	}
	return 0, false
}

func counterMetricValue(metricsText, metric, instance string) (float64, bool) {
	needle := fmt.Sprintf(`instance_id=%q`, instance)
	for _, line := range strings.Split(metricsText, "\n") {
		if !strings.HasPrefix(line, metric+"{") || !strings.Contains(line, needle) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			return v, true
		}
	}
	return 0, false
}

// chunkedCommit uploads payload as two line-boundary chunks and commits.
func (e *acceptanceEnv) chunkedCommit(instance, txn string, payload []byte) {
	e.t.Helper()
	// Split at the end of the first line so every chunk is newline terminated.
	idx := bytes.IndexByte(payload, '\n') + 1
	if idx <= 0 || idx >= len(payload) {
		idx = len(payload)
	}
	e.postExpectStatus(e.chunkURL(instance, txn, 0), payload[:idx], http.StatusAccepted)
	if idx < len(payload) {
		e.postExpectStatus(e.chunkURL(instance, txn, 1), payload[idx:], http.StatusAccepted)
	}
	e.postExpectStatus(e.commitURL(instance, txn), nil, http.StatusOK)
}

// A1: normal chunked upload + commit exposes the new value on /metrics.
func TestHTTP_A1_HappyPathChunkedCommit(t *testing.T) {
	e := newAcceptanceEnv(t, 150*time.Millisecond, time.Second, time.Hour, 0)

	payload := statusSample("a1", "green", 7)
	e.chunkedCommit("a1", "txn-a1", payload)

	if v, ok := statusMetricValue(e.getMetrics(), "a1"); !ok || v != 7 {
		t.Fatalf("/metrics status a1 = %v ok=%v, want 7", v, ok)
	}

	ps, headers := e.getStatus("a1")
	if ps.Values["dayz_metricz_status"] != 7 {
		t.Fatalf("/status a1 values = %+v, want status 7", ps.Values)
	}
	if got := headers.Get("X-Cache"); got != "MISS" {
		t.Fatalf("first status request X-Cache=%q, want MISS", got)
	}

	// Second read is served from cache while fresh.
	_, headers2 := e.getStatus("a1")
	if got := headers2.Get("X-Cache"); got != "HIT" {
		t.Fatalf("second status request X-Cache=%q, want HIT", got)
	}
}

// A2: duplicate commit must not change /metrics or /api/v1/status values.
func TestHTTP_A2_DuplicateCommitDoesNotChangeData(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, time.Hour, 0)

	e.chunkedCommit("a2", "txn-a2", statusSample("a2", "map", 11))

	// Warm the public cache with the committed value.
	ps, _ := e.getStatus("a2")
	if ps.Values["dayz_metricz_status"] != 11 {
		t.Fatalf("warm status = %+v", ps.Values)
	}

	// Duplicate commit of the same txn is rejected (409) and changes nothing.
	e.postExpectStatus(e.commitURL("a2", "txn-a2"), nil, http.StatusConflict)

	if v, ok := statusMetricValue(e.getMetrics(), "a2"); !ok || v != 11 {
		t.Fatalf("/metrics after duplicate commit = %v ok=%v, want 11", v, ok)
	}
	ps2, headers := e.getStatus("a2")
	if ps2.Values["dayz_metricz_status"] != 11 {
		t.Fatalf("/status after duplicate commit = %+v, want 11", ps2.Values)
	}
	if got := headers.Get("X-Cache"); got != "HIT" {
		t.Fatalf("fresh cache should still HIT after duplicate commit, got %q", got)
	}
}

// A3: a late chunk for a committed txn followed by another commit cannot
// overwrite the effective data.
func TestHTTP_A3_LateChunkAfterCommit(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, time.Hour, 0)

	e.chunkedCommit("a3", "txn-a3", statusSample("a3", "new-map", 21))

	// Late chunk carrying an old/high value is rejected at the door.
	e.postExpectStatus(e.chunkURL("a3", "txn-a3", 9), statusSample("a3", "old-map", 99), http.StatusConflict)

	// Re-commit the same txn: already committed -> conflict, no apply.
	e.postExpectStatus(e.commitURL("a3", "txn-a3"), nil, http.StatusConflict)

	metrics := e.getMetrics()
	if v, ok := statusMetricValue(metrics, "a3"); !ok || v != 21 {
		t.Fatalf("/metrics a3 = %v ok=%v, want 21", v, ok)
	}
	if strings.Contains(metrics, " 99") || strings.Contains(metrics, "old-map") {
		t.Fatalf("late old data leaked into /metrics:\n%s", metrics)
	}

	ps, _ := e.getStatus("a3")
	if ps.Values["dayz_metricz_status"] != 21 {
		t.Fatalf("/status a3 = %+v, want 21", ps.Values)
	}
	if strings.Contains(fmt.Sprintf("%v", ps.Labels), "old-map") {
		t.Fatalf("old label leaked into /status: %+v", ps.Labels)
	}
}

// A4: starting a new txn drops the previous unfinished one; the old commit
// returns not-found and only the new data is effective.
func TestHTTP_A4_NewTxnDropsOldUnfinished(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, time.Hour, 0)

	// Old txn: chunks uploaded, never committed.
	e.postExpectStatus(e.chunkURL("a4", "txn-old", 0), statusSample("a4", "old", 100), http.StatusAccepted)

	// New txn starts for the same instance and commits.
	e.chunkedCommit("a4", "txn-new", statusSample("a4", "new", 200))

	// The old txn's later commit is reported as not found.
	e.postExpectStatus(e.commitURL("a4", "txn-old"), nil, http.StatusNotFound)

	// A late chunk to the discarded old txn is rejected.
	e.postExpectStatus(e.chunkURL("a4", "txn-old", 1), statusSample("a4", "old", 101), http.StatusConflict)

	if v, ok := statusMetricValue(e.getMetrics(), "a4"); !ok || v != 200 {
		t.Fatalf("/metrics a4 = %v ok=%v, want 200", v, ok)
	}
	ps, _ := e.getStatus("a4")
	if ps.Values["dayz_metricz_status"] != 200 {
		t.Fatalf("/status a4 = %+v, want 200", ps.Values)
	}
}

// A5: after the staleness threshold both exits converge to status 0 and the
// long-lived public cache cannot serve the old JSON.
func TestHTTP_A5_StaleConvergesAcrossMetricsAndStatusCache(t *testing.T) {
	e := newAcceptanceEnv(t, 120*time.Millisecond, time.Second, time.Hour, 0)

	e.chunkedCommit("a5", "txn-a5", statusSample("a5", "chernarus", 55))

	// Warm the cache while fresh (MISS then HIT) with the old value.
	ps, _ := e.getStatus("a5")
	if ps.Values["dayz_metricz_status"] != 55 {
		t.Fatalf("fresh status = %+v, want 55", ps.Values)
	}
	if _, h := e.getStatus("a5"); h.Get("X-Cache") != "HIT" {
		t.Fatalf("expected cache HIT while fresh")
	}
	if v, ok := statusMetricValue(e.getMetrics(), "a5"); !ok || v != 55 {
		t.Fatalf("fresh /metrics = %v ok=%v want 55", v, ok)
	}

	// Wait beyond the threshold.
	time.Sleep(420 * time.Millisecond)

	metrics := e.getMetrics()
	v, ok := statusMetricValue(metrics, "a5")
	if !ok || v != 0 {
		t.Fatalf("stale /metrics status = %v ok=%v, want 0\n%s", v, ok, metrics)
	}
	if strings.Contains(metrics, " 55") {
		t.Fatalf("old value 55 still present in stale /metrics")
	}

	// Cached entry is still within its 1h TTL, but the staleness gate must
	// bypass it and render the converged zero view (MISS, never stale JSON).
	psStale, headers := e.getStatus("a5")
	if psStale.Values["dayz_metricz_status"] != 0 {
		t.Fatalf("stale /status value = %+v, want 0", psStale.Values)
	}
	if got := headers.Get("X-Cache"); got != "MISS" {
		t.Fatalf("stale request must bypass cache (X-Cache=MISS), got %q", got)
	}

	// A subsequent request still must not return the cached old body.
	psStale2, headers2 := e.getStatus("a5")
	if psStale2.Values["dayz_metricz_status"] != 0 {
		t.Fatalf("second stale /status value = %+v, want 0", psStale2.Values)
	}
	if got := headers2.Get("X-Cache"); got != "MISS" {
		t.Fatalf("second stale request must bypass cache, got %q", got)
	}

	// The full-instance endpoint carries the zeroed view too.
	status, _, rawAll := e.getRaw(e.base + "/api/v1/status")
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/status -> %d", status)
	}
	var all map[string]pubStatus
	if err := json.Unmarshal([]byte(rawAll), &all); err != nil {
		t.Fatalf("decode all status: %v", err)
	}
	if all["a5"].Values["dayz_metricz_status"] != 0 {
		t.Fatalf("all status a5 = %+v, want 0", all["a5"].Values)
	}
	if strings.Contains(rawAll, `"dayz_metricz_status":55`) {
		t.Fatalf("old cached value leaked into /api/v1/status: %s", rawAll)
	}
}

// A6: concurrent old/new commits for one instance leave the newer value
// effective; repeated interleavings never produce an older overwrite.
// The Prometheus exit is uncached and is the ordering authority (as in A6's
// expected result); the public JSON cache follows its configured TTL.
func TestHTTP_A6_ConcurrentNewOldCommitsNewestWins(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, 200*time.Millisecond, 0)

	const iterations = 25
	for i := 0; i < iterations; i++ {
		inst := "a6"
		oldHash := fmt.Sprintf("a6-old-%02d", i)
		newHash := fmt.Sprintf("a6-new-%02d", i)
		oldVal := float64(1000 + i)
		newVal := float64(2000 + i)

		e.postExpectStatus(e.chunkURL(inst, oldHash, 0), statusSample(inst, "old", oldVal), http.StatusAccepted)
		// Creating the new round discards the unfinished old txn (A4 semantics).
		e.postExpectStatus(e.chunkURL(inst, newHash, 0), statusSample(inst, "new", newVal), http.StatusAccepted)

		start := make(chan struct{})
		var wg sync.WaitGroup
		oldStatus, newStatus := 0, 0
		var mu sync.Mutex

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			resp := e.post(e.commitURL(inst, oldHash), nil)
			defer func() { _ = resp.Body.Close() }()
			mu.Lock()
			oldStatus = resp.StatusCode
			mu.Unlock()
		}()
		go func() {
			defer wg.Done()
			<-start
			resp := e.post(e.commitURL(inst, newHash), nil)
			defer func() { _ = resp.Body.Close() }()
			mu.Lock()
			newStatus = resp.StatusCode
			mu.Unlock()
		}()
		close(start)
		wg.Wait()

		if newStatus != http.StatusOK {
			t.Fatalf("iter %d: new commit status=%d want 200", i, newStatus)
		}
		if oldStatus != http.StatusNotFound && oldStatus != http.StatusConflict {
			t.Fatalf("iter %d: old commit status=%d want 404/409 (discarded)", i, oldStatus)
		}

		if v, ok := statusMetricValue(e.getMetrics(), inst); !ok || v != newVal {
			t.Fatalf("iter %d: /metrics a6 = %v ok=%v want %g (newer)", i, v, ok, newVal)
		}
	}

	// After the cache TTL elapses, the public exit converges to the final newest
	// committed value as well.
	time.Sleep(350 * time.Millisecond)
	ps, _ := e.getStatus("a6")
	if ps.Values["dayz_metricz_status"] != 2000+iterations-1 {
		t.Fatalf("final /status a6 = %+v want %d", ps.Values, 2000+iterations-1)
	}
}

// TestHTTP_A6_StressConcurrentRounds hammers one instance with many interleaved
// rounds to surface data races or ordering violations (run with -race).
func TestHTTP_A6_StressConcurrentRounds(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, time.Hour, 0)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				hash := fmt.Sprintf("stress-g%d-i%d", g, i)
				val := float64(g*100 + i)
				resp := e.post(e.chunkURL("a6stress", hash, 0), statusSample("a6stress", "s", val))
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()

				cresp := e.post(e.commitURL("a6stress", hash), nil)
				_, _ = io.Copy(io.Discard, cresp.Body)
				_ = cresp.Body.Close()
			}
		}(g)
	}
	wg.Wait()

	// A final clean, known-new round must establish the expected state.
	e.chunkedCommit("a6stress", "stress-final", statusSample("a6stress", "final", 4242))
	if v, ok := statusMetricValue(e.getMetrics(), "a6stress"); !ok || v != 4242 {
		t.Fatalf("final stress state = %v ok=%v want 4242", v, ok)
	}
	ps, _ := e.getStatus("a6stress")
	if ps.Values["dayz_metricz_status"] != 4242 {
		t.Fatalf("final stress /status = %+v want 4242", ps.Values)
	}
}

// A7: after GC expires an unfinished transaction, a fresh report restores
// /metrics and /api/v1/status output.
func TestHTTP_A7_GCExpiryThenRecovery(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, 70*time.Millisecond, time.Hour, 40*time.Millisecond)

	// Unfinished transaction with a short TTL.
	e.postExpectStatus(e.chunkURL("a7", "expired-txn", 0), statusSample("a7", "ghost", 777), http.StatusAccepted)

	// Wait for TTL + several GC ticks.
	deadline := time.Now().Add(2 * time.Second)
	var expired float64
	for time.Now().Before(deadline) {
		expired, _ = counterMetricValue(e.getMetrics(), "metricz_ingest_transactions_expired_total", "a7")
		if expired >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if expired < 1 {
		t.Fatalf("GC did not count expired transaction, counter=%v", expired)
	}

	// The expired txn cannot be committed anymore.
	e.postExpectStatus(e.commitURL("a7", "expired-txn"), nil, http.StatusNotFound)

	// Same instance re-reports with a brand new transaction.
	e.chunkedCommit("a7", "recovery-txn", statusSample("a7", "alive", 888))

	if v, ok := statusMetricValue(e.getMetrics(), "a7"); !ok || v != 888 {
		t.Fatalf("recovery /metrics a7 = %v ok=%v want 888", v, ok)
	}
	ps, headers := e.getStatus("a7")
	if ps.Values["dayz_metricz_status"] != 888 {
		t.Fatalf("recovery /status a7 = %+v want 888", ps.Values)
	}
	if got := headers.Get("X-Cache"); got == "" {
		t.Fatalf("missing X-Cache header")
	}
}

// A8: two instances reporting concurrently stay isolated on both exits.
func TestHTTP_A8_MultiInstanceIsolation(t *testing.T) {
	e := newAcceptanceEnv(t, 5*time.Second, time.Second, time.Hour, 0)

	var wg sync.WaitGroup
	commit := func(inst, txn, world string, val float64) {
		defer wg.Done()
		e.chunkedCommit(inst, txn, statusSample(inst, world, val))
	}
	wg.Add(2)
	go commit("alpha", "txn-alpha", "alpha-world", 1)
	go commit("beta", "txn-beta", "beta-world", 2)
	wg.Wait()

	metrics := e.getMetrics()
	va, okA := statusMetricValue(metrics, "alpha")
	vb, okB := statusMetricValue(metrics, "beta")
	if !okA || va != 1 {
		t.Fatalf("metrics alpha = %v ok=%v want 1", va, okA)
	}
	if !okB || vb != 2 {
		t.Fatalf("metrics beta = %v ok=%v want 2", vb, okB)
	}

	pa, _ := e.getStatus("alpha")
	pb, _ := e.getStatus("beta")
	if pa.Values["dayz_metricz_status"] != 1 {
		t.Fatalf("status alpha = %+v want 1", pa.Values)
	}
	if pb.Values["dayz_metricz_status"] != 2 {
		t.Fatalf("status beta = %+v want 2", pb.Values)
	}
	if worlds := pa.Labels["dayz_metricz_status"]["world"]; len(worlds) != 1 || worlds[0] != "alpha-world" {
		t.Fatalf("alpha labels world = %v, want [alpha-world]", worlds)
	}
	if worlds := pb.Labels["dayz_metricz_status"]["world"]; len(worlds) != 1 || worlds[0] != "beta-world" {
		t.Fatalf("beta labels world = %v, want [beta-world]", worlds)
	}

	status, _, rawAll := e.getRaw(e.base + "/api/v1/status")
	if status != http.StatusOK {
		t.Fatalf("all status -> %d", status)
	}
	var all map[string]pubStatus
	if err := json.Unmarshal([]byte(rawAll), &all); err != nil {
		t.Fatalf("all status decode: %v", err)
	}
	if all["alpha"].Values["dayz_metricz_status"] != 1 || all["beta"].Values["dayz_metricz_status"] != 2 {
		t.Fatalf("all status values wrong: alpha=%+v beta=%+v", all["alpha"].Values, all["beta"].Values)
	}
}

// TestHTTP_A7_CacheInvalidatedOnReReportAfterStale covers the recovery path
// through the public cache: after the instance went stale and the cache held
// the zeroed view, a fresh commit must invalidate the cached response so
// /api/v1/status immediately returns the new value (not the cached zero).
func TestHTTP_A7_CacheInvalidatedOnReReportAfterStale(t *testing.T) {
	e := newAcceptanceEnv(t, 120*time.Millisecond, time.Second, time.Hour, 0)

	e.chunkedCommit("recache", "txn-rc-1", statusSample("recache", "w", 10))

	ps, headers := e.getStatus("recache")
	if ps.Values["dayz_metricz_status"] != 10 || headers.Get("X-Cache") != "MISS" {
		t.Fatalf("fresh status: %+v cache=%q", ps.Values, headers.Get("X-Cache"))
	}
	if _, h := e.getStatus("recache"); h.Get("X-Cache") != "HIT" {
		t.Fatalf("expected warm cache HIT")
	}

	// Cross the stale threshold; the status exit must render zero and refresh
	// the cache with the zeroed body (still inside its 1h TTL).
	time.Sleep(320 * time.Millisecond)
	psStale, hStale := e.getStatus("recache")
	if psStale.Values["dayz_metricz_status"] != 0 || hStale.Get("X-Cache") != "MISS" {
		t.Fatalf("stale status: %+v cache=%q", psStale.Values, hStale.Get("X-Cache"))
	}

	// Recovery: a brand-new transaction reports value 99 and commits.
	e.chunkedCommit("recache", "txn-rc-2", statusSample("recache", "w", 99))

	// The cached zeroed response must have been invalidated: immediate read is
	// the new value and reported MISS (not a stale HIT/zero).
	psRecovered, hRecovered := e.getStatus("recache")
	if psRecovered.Values["dayz_metricz_status"] != 99 {
		t.Fatalf("recovered status = %+v, want 99 (cache was not invalidated)", psRecovered.Values)
	}
	if hRecovered.Get("X-Cache") != "MISS" {
		t.Fatalf("post-recovery status X-Cache=%q, want MISS after invalidation", hRecovered.Get("X-Cache"))
	}

	if v, ok := statusMetricValue(e.getMetrics(), "recache"); !ok || v != 99 {
		t.Fatalf("recovered /metrics = %v ok=%v want 99", v, ok)
	}

	// A follow-up read now serves the fresh cached body (HIT) with 99.
	psAgain, hAgain := e.getStatus("recache")
	if psAgain.Values["dayz_metricz_status"] != 99 || hAgain.Get("X-Cache") != "HIT" {
		t.Fatalf("follow-up status = %+v cache=%q want 99/HIT", psAgain.Values, hAgain.Get("X-Cache"))
	}
}
