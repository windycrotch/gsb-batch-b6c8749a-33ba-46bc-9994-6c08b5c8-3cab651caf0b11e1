package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jesseheady/technician/internal/check"
	"github.com/jesseheady/technician/internal/config"
)

// scriptedChecker returns a fixed sequence of results per call and is safe for
// concurrent use; it counts calls.
type scriptedChecker struct {
	mu      sync.Mutex
	results []*check.Result
	calls   int
}

func (c *scriptedChecker) Type() config.CheckType { return config.CheckTypeHTTP }

func (c *scriptedChecker) Run(_ context.Context, _ *config.CheckConfig, _ *config.Origin) *check.Result {
	c.mu.Lock()
	idx := c.calls
	c.calls++
	c.mu.Unlock()
	if idx < len(c.results) {
		// Return a copy so a later mutation of the stored value cannot leak into
		// an already-published result.
		cp := *c.results[idx]
		return &cp
	}
	last := *c.results[len(c.results)-1]
	return &last
}

// TestSchedulerPublishesSingleFinalResultOnRetrySuccess verifies a check that
// fails once and then succeeds on a retry publishes exactly one result — the
// success — with no intermediate failure leaking to downstream consumers.
func TestSchedulerPublishesSingleFinalResultOnRetrySuccess(t *testing.T) {
	c := &scriptedChecker{results: []*check.Result{
		{Success: false, Error: "first attempt failed", Duration: time.Second},
		{Success: true, Duration: 200 * time.Millisecond},
	}}
	reg := NewCheckerRegistry()
	reg.Register(c)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:     "retry-then-up",
		Type:     config.CheckTypeHTTP,
		Schedule: "0 0 0 1 1 *", // never fires during the test
		Retry:    &config.RetryPolicy{Count: 1, Delay: 10 * time.Millisecond},
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res := <-s.Results()
	if res == nil || !res.Success {
		t.Fatalf("expected the final success, got %+v", res)
	}
	if res.Retries != 1 {
		t.Errorf("expected 1 retry recorded on the final result, got %d", res.Retries)
	}

	// No second result should follow; the intermediate failure is never emitted.
	select {
	case extra := <-s.Results():
		t.Fatalf("expected exactly one published result, got another: %+v", extra)
	case <-time.After(500 * time.Millisecond):
	}

	s.Stop(time.Second)
}

// TestSchedulerPublishesSingleFailureAfterRetryExhaustion verifies a check that
// keeps failing publishes exactly one result once retries are exhausted.
func TestSchedulerPublishesSingleFailureAfterRetryExhaustion(t *testing.T) {
	c := &scriptedChecker{results: []*check.Result{
		{Success: false, Error: "down", Duration: time.Second},
	}}
	reg := NewCheckerRegistry()
	reg.Register(c)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:     "always-down",
		Type:     config.CheckTypeHTTP,
		Schedule: "0 0 0 1 1 *",
		Retry:    &config.RetryPolicy{Count: 2, Delay: 5 * time.Millisecond},
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res := <-s.Results()
	if res == nil || res.Success {
		t.Fatalf("expected the final failure, got %+v", res)
	}
	if res.Retries != 2 {
		t.Errorf("expected 2 retries recorded, got %d", res.Retries)
	}

	select {
	case extra := <-s.Results():
		t.Fatalf("expected exactly one published result, got another: %+v", extra)
	case <-time.After(500 * time.Millisecond):
	}

	s.Stop(time.Second)
}

// TestSchedulerDegradedUsesFinalRetryLatency verifies degraded_after judges the
// final result on its own latency: a slow first failure must not mark the
// retry success as degraded, and having retried does not change the yardstick.
func TestSchedulerDegradedUsesFinalRetryLatency(t *testing.T) {
	c := &scriptedChecker{results: []*check.Result{
		{Success: false, Error: "slow first failure", Duration: 5 * time.Second},
		{Success: true, Duration: 100 * time.Millisecond},
	}}
	reg := NewCheckerRegistry()
	reg.Register(c)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:          "slow-first-fast-retry",
		Type:          config.CheckTypeHTTP,
		Schedule:      "0 0 0 1 1 *",
		DegradedAfter: 200 * time.Millisecond,
		Retry:         &config.RetryPolicy{Count: 1, Delay: 5 * time.Millisecond},
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res := <-s.Results()
	if res == nil || !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if res.Degraded {
		t.Errorf("retry success at %v (under 200ms) must not be degraded by the first failure latency",
			res.Duration)
	}

	s.Stop(time.Second)
}

// TestSchedulerDegradedOnSlowFinalSuccess verifies a genuinely slow final result
// is still marked degraded.
func TestSchedulerDegradedOnSlowFinalSuccess(t *testing.T) {
	c := &scriptedChecker{results: []*check.Result{
		{Success: true, Duration: 500 * time.Millisecond},
	}}
	reg := NewCheckerRegistry()
	reg.Register(c)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:          "slow-final",
		Type:          config.CheckTypeHTTP,
		Schedule:      "0 0 0 1 1 *",
		DegradedAfter: 200 * time.Millisecond,
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res := <-s.Results()
	if res == nil || !res.Success {
		t.Fatalf("expected success, got %+v", res)
	}
	if !res.Degraded {
		t.Errorf("expected a slow final success to be degraded")
	}

	s.Stop(time.Second)
}

// blockingChecker blocks its Run until released, so a test can pin a check in
// flight while shutdown begins.
type blockingChecker struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingChecker) Type() config.CheckType { return config.CheckTypeHTTP }

func (c *blockingChecker) Run(_ context.Context, _ *config.CheckConfig, _ *config.Origin) *check.Result {
	c.once.Do(func() { close(c.started) })
	<-c.release
	return &check.Result{Success: true, Duration: 100 * time.Millisecond}
}

// TestSchedulerStopMidRetryWaitPublishesNothing verifies a shutdown that
// arrives while a check is waiting between retry attempts cancels the run and
// publishes no half-finished result.
func TestSchedulerStopMidRetryWaitPublishesNothing(t *testing.T) {
	m := &mockChecker{results: []*check.Result{{Success: false, Error: "first failed"}}}
	reg := NewCheckerRegistry()
	reg.Register(m)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:     "stop-during-wait",
		Type:     config.CheckTypeHTTP,
		Schedule: "0 0 0 1 1 *",
		Retry:    &config.RetryPolicy{Count: 5, Delay: time.Hour},
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Give the first attempt time to record its failure and enter the 1h wait,
	// then shut down with a short grace so the wait is cancelled.
	time.Sleep(50 * time.Millisecond)
	s.Stop(50 * time.Millisecond)

	// A cancelled run publishes nothing. The results channel is already closed
	// by Stop, so only a non-zero result would indicate a half-finished verdict.
	select {
	case res, ok := <-s.Results():
		if ok && res != nil {
			t.Fatalf("expected no result for a cancelled run, got %+v", res)
		}
	default:
	}
}

// TestSchedulerStopWithinGracePublishesFinalResult verifies a run that finishes
// inside the grace window publishes its single final result before the results
// channel closes.
func TestSchedulerStopWithinGracePublishesFinalResult(t *testing.T) {
	b := &blockingChecker{started: make(chan struct{}), release: make(chan struct{})}
	reg := NewCheckerRegistry()
	reg.Register(b)

	cfg := &config.Config{}
	checks := []config.CheckConfig{{
		Name:     "finish-within-grace",
		Type:     config.CheckTypeHTTP,
		Schedule: "0 0 0 1 1 *",
	}}
	s := New(cfg, checks, reg, "")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	<-b.started // the run is now in flight

	stopped := make(chan struct{})
	go func() {
		s.Stop(2 * time.Second)
		close(stopped)
	}()

	// Let shutdown begin, then release the check inside the grace window.
	time.Sleep(50 * time.Millisecond)
	close(b.release)

	var results []*check.Result
	for res := range s.Results() {
		results = append(results, res)
	}
	<-stopped

	if len(results) != 1 {
		t.Fatalf("expected exactly one final result, got %d: %+v", len(results), results)
	}
	if !results[0].Success {
		t.Fatalf("expected a successful final result, got %+v", results[0])
	}
}
