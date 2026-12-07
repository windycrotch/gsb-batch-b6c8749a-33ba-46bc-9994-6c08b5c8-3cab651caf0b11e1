package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jesseheady/technician/internal/budget"
	"github.com/jesseheady/technician/internal/check"
	"github.com/jesseheady/technician/internal/config"
	"github.com/jesseheady/technician/internal/notify"
	"github.com/jesseheady/technician/internal/scheduler"
	"github.com/jesseheady/technician/internal/status"
)

// --- fixtures ---------------------------------------------------------------

// targetServer answers the first `okHits` requests with 200 and every later
// request with 500. Set okHits to 0 for an always-failing target.
type targetServer struct {
	*httptest.Server
	hits atomic.Int64
	ok   int64
}

func newTargetServer(okHits int64) *targetServer {
	ts := &targetServer{ok: okHits}
	ts.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ts.hits.Add(1) <= ts.ok {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	return ts
}

// webhookReceiver records every JSON payload a Technician webhook posts. A real
// notify.Manager POSTs to it, so this exercises the whole notification path.
type webhookReceiver struct {
	*httptest.Server
	mu       sync.Mutex
	payloads []map[string]any
}

func newWebhookReceiver() *webhookReceiver {
	wr := &webhookReceiver{}
	wr.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p map[string]any
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		wr.mu.Lock()
		wr.payloads = append(wr.payloads, p)
		wr.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	return wr
}

func (wr *webhookReceiver) events() []map[string]any {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	cp := make([]map[string]any, len(wr.payloads))
	copy(cp, wr.payloads)
	return cp
}

func (wr *webhookReceiver) countOfType(eventType string) int {
	n := 0
	for _, p := range wr.events() {
		if t, _ := p["type"].(string); t == eventType {
			n++
		}
	}
	return n
}

const e2eConfigTemplate = `service: e2e
metrics:
  prometheus:
    listen: ":0"
webhooks:
  - url: %s
    type: generic
    events: [check_down, check_up]
    cooldown: 1m
`

// writeConfigDir writes technician.yml (with the given webhook URL) and
// checks.yml into a fresh dir, returning the main config path.
func writeConfigDir(t *testing.T, webhookURL, checksYAML string) string {
	t.Helper()
	dir := t.TempDir()
	mainCfg := fmt.Sprintf(e2eConfigTemplate, webhookURL)
	if err := os.WriteFile(filepath.Join(dir, "technician.yml"), []byte(mainCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "checks.yml"), []byte(checksYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "technician.yml")
}

// harness bundles everything the worker wires together for result draining.
type harness struct {
	cfg      *config.Config
	checks   []config.CheckConfig
	sched    *scheduler.Scheduler
	drain    *resultDrain
	notifier *notify.Manager
}

// newHarness loads a config dir and builds the real scheduler + drain pipeline.
func newHarness(t *testing.T, cfgPath string) *harness {
	t.Helper()
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	checks, err := config.LoadChecks(config.ResolveChecksPath(cfgPath))
	if err != nil {
		t.Fatalf("load checks: %v", err)
	}
	budgets, _ := budget.LoadBudgetsFromDir(cfgPath)

	store := status.NewStore(cfg.Service, cfg.ResolveOrigin("local"), filepath.Join(filepath.Dir(cfgPath), "status.json"))
	store.Reconcile(checks)

	notifier := notify.NewManager(cfg.Webhooks)
	reg := scheduler.NewCheckerRegistry()
	reg.Register(check.NewHTTPChecker())

	drain := &resultDrain{
		ctx:      context.Background(),
		store:    store,
		notifier: notifier,
		budgets:  budgets,
		origin:   cfg.ResolveOrigin("local"),
	}
	return &harness{
		cfg:      cfg,
		checks:   checks,
		sched:    scheduler.New(cfg, checks, reg, "local"),
		drain:    drain,
		notifier: notifier,
	}
}

// run starts the scheduler, gives in-flight startup runs up to grace to finish,
// stops, then drains every buffered result through the real downstream
// pipeline. Stop waits for in-flight checks before closing the channel, so the
// results are complete by the time we iterate them. It returns what the worker
// would have processed.
func (h *harness) run(t *testing.T, grace time.Duration) []*check.Result {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := h.sched.Start(ctx); err != nil {
		t.Fatalf("start scheduler: %v", err)
	}

	// The startup run lands in the buffered results channel; Stop waits for it
	// (within grace) before closing the channel, so nothing is lost.
	h.sched.Stop(grace)

	var processed []*check.Result
	for res := range h.sched.Results() {
		h.drain.process(res)
		processed = append(processed, res)
	}
	h.notifier.WaitTimeout(3 * time.Second)
	return processed
}

// --- acceptance tests --------------------------------------------------------

// TestE2ERetryThenSuccessProducesOneSuccessAndNoAlert reproduces the acceptance
// case: a check that fails once then succeeds produces exactly one successful
// result on the status page and fires no check_down webhook.
func TestE2ERetryThenSuccessProducesOneSuccessAndNoAlert(t *testing.T) {
	// First request 500, every later request 200 — the classic flaky target.
	var hits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	receiver := newWebhookReceiver()
	defer receiver.Close()

	checksYAML := fmt.Sprintf(`- name: e2e-flaky
  type: http
  url: %s/
  expected_status: 200
  schedule: "0 0 0 1 1 *"
  retry:
    count: 2
    delay: 20ms
`, target.URL)
	cfgPath := writeConfigDir(t, receiver.URL, checksYAML)

	h := newHarness(t, cfgPath)
	results := h.run(t, 5*time.Second)

	if len(results) != 1 {
		t.Fatalf("expected exactly 1 published result, got %d", len(results))
	}
	if !results[0].Success {
		t.Fatalf("expected the single result to be a success, got %+v", results[0])
	}
	if results[0].Retries != 1 {
		t.Errorf("expected the success to record 1 retry, got %d", results[0].Retries)
	}

	snap := h.drain.store.Snapshot()
	if snap.Summary.Up != 1 || snap.Summary.Down != 0 {
		t.Fatalf("status page should show 1 up / 0 down, got up=%d down=%d", snap.Summary.Up, snap.Summary.Down)
	}
	if got := len(snap.Checks[0].History); got != 1 {
		t.Fatalf("status history should hold exactly 1 entry, got %d", got)
	}

	if n := receiver.countOfType("check_down"); n != 0 {
		t.Fatalf("expected no check_down webhook for a retried success, got %d", n)
	}
}

// TestE2EExhaustedRetriesProduceSingleFailure verifies a persistently failing
// check yields exactly one failing result after retries exhaust, visible once on
// the status page and no alert (one failure is below the alert threshold).
func TestE2EExhaustedRetriesProduceSingleFailure(t *testing.T) {
	target := newTargetServer(0) // always 500
	defer target.Close()

	receiver := newWebhookReceiver()
	defer receiver.Close()

	checksYAML := fmt.Sprintf(`- name: e2e-down
  type: http
  url: %s/
  expected_status: 200
  schedule: "0 0 0 1 1 *"
  retry:
    count: 2
    delay: 20ms
`, target.URL)
	cfgPath := writeConfigDir(t, receiver.URL, checksYAML)

	h := newHarness(t, cfgPath)
	results := h.run(t, 5*time.Second)

	if len(results) != 1 {
		t.Fatalf("expected exactly 1 published result after retries, got %d", len(results))
	}
	if results[0].Success {
		t.Fatalf("expected the single result to be a failure, got %+v", results[0])
	}
	if results[0].Retries != 2 {
		t.Errorf("expected retries exhausted at 2, got %d", results[0].Retries)
	}

	snap := h.drain.store.Snapshot()
	if snap.Summary.Down != 1 {
		t.Fatalf("status page should show 1 down, got %d", snap.Summary.Down)
	}
	if got := len(snap.Checks[0].History); got != 1 {
		t.Fatalf("status history should hold exactly 1 entry, got %d", got)
	}

	// A single final failure is below the 3-consecutive alert threshold.
	if n := receiver.countOfType("check_down"); n != 0 {
		t.Fatalf("expected no check_down webhook for a single failure, got %d", n)
	}
}

// TestE2EShutdownMidRetryProducesNoPartialResult verifies a shutdown landing
// while a check waits between retries publishes no result at all: no duplicate
// and no half-finished verdict reaches the status page or webhooks.
func TestE2EShutdownMidRetryProducesNoPartialResult(t *testing.T) {
	target := newTargetServer(0) // always fails
	defer target.Close()

	receiver := newWebhookReceiver()
	defer receiver.Close()

	checksYAML := fmt.Sprintf(`- name: e2e-shutdown
  type: http
  url: %s/
  expected_status: 200
  schedule: "0 0 0 1 1 *"
  retry:
    count: 5
    delay: 1h
`, target.URL)
	cfgPath := writeConfigDir(t, receiver.URL, checksYAML)

	h := newHarness(t, cfgPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := h.sched.Start(ctx); err != nil {
		t.Fatalf("start scheduler: %v", err)
	}

	// The first attempt fails, then the run sits in the 1h retry wait. Give it
	// time to get there, then stop with a short grace so the wait is cancelled.
	time.Sleep(100 * time.Millisecond)
	h.sched.Stop(100 * time.Millisecond)

	var processed []*check.Result
	for res := range h.sched.Results() {
		h.drain.process(res)
		processed = append(processed, res)
	}

	if len(processed) != 0 {
		t.Fatalf("expected no result from a run cancelled mid-retry, got %d: %+v", len(processed), processed)
	}
	if n := len(h.drain.store.Snapshot().Checks); n != 0 {
		t.Fatalf("expected an empty status page after a cancelled run, got %d checks", n)
	}
	if n := len(receiver.events()); n != 0 {
		t.Fatalf("expected no webhook events for a cancelled run, got %d", n)
	}
}
