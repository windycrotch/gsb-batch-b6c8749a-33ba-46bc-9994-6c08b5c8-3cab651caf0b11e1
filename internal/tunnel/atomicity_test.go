package tunnel

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/batonogov/xray-health-exporter/internal/config"
	"github.com/batonogov/xray-health-exporter/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// recordingMetrics wraps a MetricsUpdater and counts every published write, so
// tests can prove a retired checker stops writing after metric cleanup.
type recordingMetrics struct {
	inner   MetricsUpdater
	mu      sync.Mutex
	updates int
	errors  int
}

func (r *recordingMetrics) Update(name string, ml MetricLabels, result CheckResult) {
	r.mu.Lock()
	r.updates++
	r.mu.Unlock()
	r.inner.Update(name, ml, result)
}

func (r *recordingMetrics) RecordError(name string, ml MetricLabels, err error) {
	r.mu.Lock()
	r.errors++
	r.mu.Unlock()
	r.inner.RecordError(name, ml, err)
}

func (r *recordingMetrics) counts() (updates, errors int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.updates, r.errors
}

func writeNativeConfig(t *testing.T, dir, name, outbound string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(fmt.Sprintf(`{"outbounds":[{"protocol":%q}]}`, outbound)), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func portStillListening(t *testing.T, port int) bool {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// TestReconcileRollbackKeepsOldSetPortsAndGeneration is the failure path: a
// candidate that cannot start must leave the previously running set, its ports,
// and the configuration generation completely untouched (no half new set, no
// released old port).
func TestReconcileRollbackKeepsOldSetPortsAndGeneration(t *testing.T) {
	dir := t.TempDir()
	good := writeNativeConfig(t, dir, "good.json", "freedom")
	// Loads and parses, but xray core rejects the unknown protocol at start.
	bad := writeNativeConfig(t, dir, "bad.json", "definitely-not-a-protocol")

	configPath := filepath.Join(dir, "config.yaml")
	first := fmt.Sprintf("tunnels:\n  - name: keep\n    xray_config_file: %q\n    check_interval: 30s\n", good)
	if err := os.WriteFile(configPath, []byte(first), 0600); err != nil {
		t.Fatal(err)
	}

	tm := NewTunnelManager(mockChecker{}, NewPrometheusMetrics())
	genBefore := testutil.ToFloat64(metrics.ExporterConfigGeneration)
	if err := tm.reloadConfig(configPath); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	defer func() { StopTunnels(tm.instances) }()

	if len(tm.instances) != 1 {
		t.Fatalf("expected 1 running tunnel, got %d", len(tm.instances))
	}
	kept := tm.instances[0]
	keptPort := kept.SocksPort
	if gen := testutil.ToFloat64(metrics.ExporterConfigGeneration); gen != genBefore+1 {
		t.Fatalf("generation after first apply = %v, want %v", gen, genBefore+1)
	}

	// Same retained tunnel plus a new tunnel that fails inside InitTunnel.
	second := fmt.Sprintf(
		"tunnels:\n  - name: keep\n    xray_config_file: %q\n    check_interval: 30s\n  - name: broken\n    xray_config_file: %q\n    check_interval: 30s\n",
		good, bad)
	if err := os.WriteFile(configPath, []byte(second), 0600); err != nil {
		t.Fatal(err)
	}

	if err := tm.reloadConfig(configPath); err == nil {
		t.Fatal("expected reload to fail when a new tunnel cannot start")
	}

	tm.mu.RLock()
	applied := tm.instances
	gen := tm.generation
	tm.mu.RUnlock()
	if len(applied) != 1 || applied[0] != kept {
		t.Fatalf("rollback changed the running set: %v", applied)
	}
	if gen != 1 {
		t.Fatalf("generation advanced on failed apply: %d", gen)
	}
	if got := testutil.ToFloat64(metrics.ExporterConfigGeneration); got != genBefore+1 {
		t.Fatalf("generation metric = %v, want unchanged %v", got, genBefore+1)
	}
	if !portStillListening(t, keptPort) {
		t.Fatal("old tunnel's SOCKS port was released by the failed rebuild")
	}
}

// TestInstanceMetricsGuardDropsRetiredGenerationWrites proves at the unit level
// that a checker belonging to a retired generation cannot recreate its
// xray_tunnel_* series after cleanup, while the current generation still writes.
func TestInstanceMetricsGuardDropsRetiredGenerationWrites(t *testing.T) {
	tm := NewTunnelManager(mockChecker{}, NewPrometheusMetrics())
	ti := &TunnelInstance{Name: "gen-old", generation: 1}
	rec := &recordingMetrics{inner: NewPrometheusMetrics()}
	guard := &instanceMetricsGuard{ti: ti, tm: tm, next: rec}

	guard.Update(ti.Name, MetricLabels{}, CheckResult{Up: true})
	guard.RecordError(ti.Name, MetricLabels{}, fmt.Errorf("boom"))
	if u, e := rec.counts(); u != 1 || e != 1 {
		t.Fatalf("active generation writes were dropped: updates=%d errors=%d", u, e)
	}

	tm.mu.Lock()
	tm.retired[ti] = struct{}{}
	tm.mu.Unlock()

	guard.Update(ti.Name, MetricLabels{}, CheckResult{Up: false})
	guard.RecordError(ti.Name, MetricLabels{}, fmt.Errorf("again"))
	if u, e := rec.counts(); u != 1 || e != 1 {
		t.Fatalf("retired generation wrote metrics: updates=%d errors=%d", u, e)
	}

	// A current-generation instance sharing the same labels is never suppressed.
	current := &TunnelInstance{Name: "gen-new", generation: 2}
	guardCurrent := &instanceMetricsGuard{ti: current, tm: tm, next: rec}
	guardCurrent.Update(current.Name, MetricLabels{}, CheckResult{Up: true})
	if u, _ := rec.counts(); u != 2 {
		t.Fatalf("current generation write was suppressed: updates=%d", u)
	}
}

// TestReconcileRetiresBeforeJoiningAndCleansSeries is the ordering guarantee:
// the removed instance is marked retired before its checker is joined, and the
// metric series are deleted only after the checker has fully stopped.
func TestReconcileRetiresBeforeJoiningAndCleansSeries(t *testing.T) {
	dir := t.TempDir()
	oldCfg := writeNativeConfig(t, dir, "old.json", "freedom")
	newCfg := writeNativeConfig(t, dir, "new.json", "freedom")
	path := filepath.Join(dir, "config.yaml")
	write := func(cfgFile, name string) {
		body := fmt.Sprintf("tunnels:\n  - name: %q\n    xray_config_file: %q\n    check_interval: 1ns\n    check_timeout: 1s\n", name, cfgFile)
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}

	blocker := blockingLifecycleChecker{started: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(blocker.release) })

	tm := NewTunnelManager(blocker, NewPrometheusMetrics())
	write(oldCfg, "old-tunnel")
	if err := tm.reloadConfig(path); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	defer func() { StopTunnels(tm.instances) }()
	oldInstance := tm.instances[0]
	oldLabels := tunnelMetricLabels(oldInstance)

	select {
	case <-blocker.started:
	case <-time.After(time.Second):
		t.Fatal("first checker did not start")
	}

	// Replace the tunnel; the second reload must retire the old instance and
	// then block joining its still-in-flight checker.
	write(newCfg, "new-tunnel")
	reloadDone := make(chan error, 1)
	go func() { reloadDone <- tm.reloadConfig(path) }()

	retiredObserved := false
	deadline := time.After(2 * time.Second)
	for !retiredObserved {
		select {
		case <-deadline:
			t.Fatal("removed instance was not marked retired before checker join")
		default:
		}
		tm.mu.RLock()
		_, retiredObserved = tm.retired[oldInstance]
		tm.mu.RUnlock()
		if !retiredObserved {
			time.Sleep(time.Millisecond)
		}
	}

	// While the old check is still in flight, reload must not have completed.
	select {
	case err := <-reloadDone:
		t.Fatalf("reload finished before the in-flight checker was joined: %v", err)
	default:
	}

	releaseOnce.Do(func() { close(blocker.release) })
	select {
	case err := <-reloadDone:
		if err != nil {
			t.Fatalf("replacement reload: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reload did not converge after checker release")
	}

	if len(tm.instances) != 1 || tm.instances[0] == oldInstance {
		t.Fatal("old tunnel was not replaced")
	}
	if metricExistsWithLabels(t, "xray_tunnel_up", prometheusLabels(oldLabels)) {
		t.Fatal("removed tunnel's xray_tunnel_up series survived cleanup")
	}
	tm.mu.RLock()
	_, stillRetired := tm.retired[oldInstance]
	tm.mu.RUnlock()
	if stillRetired {
		t.Fatal("retired bookkeeping was not released after checker join")
	}
}

func prometheusLabels(values []string) map[string]string {
	return map[string]string{
		"name":     values[0],
		"server":   values[1],
		"security": values[2],
		"sni":      values[3],
	}
}

// TestConcurrentReloadSerializesAndConverges is the concurrency path: a hot
// reload and scheduled refreshes arriving together must be applied one at a
// time, never double-binding a port, and must converge to a single instance.
func TestConcurrentReloadSerializesAndConverges(t *testing.T) {
	dir := t.TempDir()
	native := writeNativeConfig(t, dir, "native.json", "freedom")
	path := filepath.Join(dir, "config.yaml")
	body := fmt.Sprintf("tunnels:\n  - name: only\n    xray_config_file: %q\n    check_interval: 30s\n", native)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}

	tm := NewTunnelManager(mockChecker{}, NewPrometheusMetrics())
	// Establish the baseline set first, so the concurrent reloads below are all
	// re-applications of an identical configuration rather than the initial build.
	if err := tm.reloadConfig(path); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	defer func() { StopTunnels(tm.instances) }()
	genBefore := testutil.ToFloat64(metrics.ExporterConfigGeneration)
	reloadAttemptsBefore := testutil.ToFloat64(metrics.ExporterConfigReloadTotal)
	const reloads = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int32
	for i := 0; i < reloads; i++ {
		wg.Add(1)
		go func(refresh bool) {
			defer wg.Done()
			<-start
			if err := tm.reloadConfigContext(context.Background(), path, refresh); err != nil {
				failures.Add(1)
			}
		}(i%2 == 0)
	}
	close(start)
	wg.Wait()

	if failures.Load() != 0 {
		t.Fatalf("%d concurrent reloads failed (port double-bind or double apply)", failures.Load())
	}
	if len(tm.instances) != 1 {
		t.Fatalf("concurrent reloads produced %d instances, want exactly 1", len(tm.instances))
	}
	// All reloads were serialized and attempted, but the tunnel set never
	// changed, so the generation must stay frozen while every attempt is still
	// counted. This proves identical configs are applied at most once as a set
	// change and never twice concurrently.
	if got := testutil.ToFloat64(metrics.ExporterConfigGeneration); got != genBefore {
		t.Fatalf("generation moved %v on identical configs, want unchanged %v", got, genBefore)
	}
	if got := testutil.ToFloat64(metrics.ExporterConfigReloadTotal) - reloadAttemptsBefore; got != float64(reloads) {
		t.Fatalf("reload attempts counted = %v, want %d", got, reloads)
	}
}

// TestConcurrentReloadWithChangingConfigAdvancesGenerationOncePerSet proves the
// generation moves exactly with the distinct tunnel sets when concurrent
// reloads carry an actually changing configuration, without ever converging on
// a partial set or double-binding a port.
func TestConcurrentReloadWithChangingConfigAdvancesGenerationOncePerSet(t *testing.T) {
	dir := t.TempDir()
	first := writeNativeConfig(t, dir, "first.json", "freedom")
	second := writeNativeConfig(t, dir, "second.json", "freedom")
	path := filepath.Join(dir, "config.yaml")
	write := func(cfgFile string) {
		body := fmt.Sprintf("tunnels:\n  - name: only\n    xray_config_file: %q\n    check_interval: 30s\n", cfgFile)
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}

	write(first)
	tm := NewTunnelManager(mockChecker{}, NewPrometheusMetrics())
	if err := tm.reloadConfig(path); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	defer func() { StopTunnels(tm.instances) }()
	genBefore := testutil.ToFloat64(metrics.ExporterConfigGeneration)

	write(second)
	const reloads = 6
	start := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int32
	for i := 0; i < reloads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := tm.reloadConfigContext(context.Background(), path, false); err != nil {
				failures.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if failures.Load() != 0 {
		t.Fatalf("concurrent changing reloads failed: %d", failures.Load())
	}
	if len(tm.instances) != 1 {
		t.Fatalf("expected exactly one converged instance, got %d", len(tm.instances))
	}
	// The set changed first -> second exactly once; subsequent identical
	// reloads must not advance it further.
	if got := testutil.ToFloat64(metrics.ExporterConfigGeneration); got != genBefore+1 {
		t.Fatalf("generation = %v, want exactly one advance to %v", got, genBefore+1)
	}
}

// TestFailedSubscriptionRefreshKeepsCommittedStateAtomic is the refresh-failure
// path: running tunnels and ports stay up on the last-good list, the success
// timestamp freezes, the error counter accumulates, and the source reports
// down while still serving its previously accepted servers.
func TestFailedSubscriptionRefreshKeepsCommittedStateAtomic(t *testing.T) {
	metrics.CleanupSubscriptionMetrics(nil)
	defer metrics.CleanupSubscriptionMetrics(nil)

	var healthy atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			http.Error(w, "outage", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, `{"remarks":"sub","outbounds":[{"protocol":"freedom"}]}`)
	}))
	defer server.Close()

	dir := t.TempDir()
	native := writeNativeConfig(t, dir, "static.json", "freedom")
	path := filepath.Join(dir, "config.yaml")
	body := fmt.Sprintf(
		"tunnels:\n  - name: static\n    xray_config_file: %q\n    check_interval: 30s\nsubscriptions:\n  - name: src\n    url: %q\n    update_interval: 1h\n",
		native, server.URL)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}

	healthy.Store(true)
	tm := NewTunnelManager(mockChecker{}, NewPrometheusMetrics())
	if err := tm.reloadConfig(path); err != nil {
		t.Fatalf("initial reload: %v", err)
	}
	defer func() { StopTunnels(tm.instances) }()
	if len(tm.instances) != 2 {
		t.Fatalf("expected static + subscription tunnel, got %d", len(tm.instances))
	}
	original := append([]*TunnelInstance(nil), tm.instances...)
	originalPorts := map[int]bool{}
	for _, ti := range original {
		originalPorts[ti.SocksPort] = true
	}

	lastSuccess := testutil.ToFloat64(metrics.SubscriptionLastSuccess.WithLabelValues("src"))
	if lastSuccess == 0 {
		t.Fatal("accepted subscription did not record a success timestamp")
	}

	healthy.Store(false)
	for key, state := range tm.sources {
		state.lastAttempt = time.Time{}
		tm.sources[key] = state
	}
	if err := tm.reloadConfigContext(context.Background(), path, true); err != nil {
		t.Fatalf("refresh with last-good cache should still apply: %v", err)
	}

	if len(tm.instances) != 2 {
		t.Fatalf("failed refresh changed tunnel count: %d", len(tm.instances))
	}
	for i, ti := range tm.instances {
		if ti != original[i] {
			t.Fatal("failed refresh replaced a running tunnel")
		}
		if !originalPorts[ti.SocksPort] || !portStillListening(t, ti.SocksPort) {
			t.Fatal("failed refresh released a working port")
		}
	}

	if got := testutil.ToFloat64(metrics.SubscriptionUp.WithLabelValues("src")); got != 0 {
		t.Fatalf("subscription up = %v, want 0 after failed fetch", got)
	}
	if got := testutil.ToFloat64(metrics.SubscriptionRefreshErrors.WithLabelValues("src")); got != 1 {
		t.Fatalf("refresh errors = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.SubscriptionLastSuccess.WithLabelValues("src")); got != lastSuccess {
		t.Fatalf("last success moved on failed fetch: %v, want frozen %v", got, lastSuccess)
	}
	if got := testutil.ToFloat64(metrics.SubscriptionServers.WithLabelValues("src")); got != 1 {
		t.Fatalf("accepted servers = %v, want last-good count 1", got)
	}

	// A subsequent failed candidate must not poison the last-good cache: once
	// the source recovers, the same configuration applies without losing tunnels.
	healthy.Store(true)
	for key, state := range tm.sources {
		state.lastAttempt = time.Time{}
		tm.sources[key] = state
	}
	if err := tm.reloadConfigContext(context.Background(), path, true); err != nil {
		t.Fatalf("recovery reload: %v", err)
	}
	if len(tm.sources) != 1 || len(tm.sources[subscriptionKey(config.Subscription{URL: server.URL, UpdateInterval: "1h", Name: "src"})].tunnels) != 1 {
		t.Fatal("last-good subscription cache was lost")
	}
}
