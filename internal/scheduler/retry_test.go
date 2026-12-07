package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/jesseheady/technician/internal/check"
	"github.com/jesseheady/technician/internal/config"
)

type mockChecker struct {
	results []*check.Result
	calls   int
}

func (m *mockChecker) Type() config.CheckType { return config.CheckTypeHTTP }

func (m *mockChecker) Run(ctx context.Context, cfg *config.CheckConfig, origin *config.Origin) *check.Result {
	idx := m.calls
	m.calls++
	if idx < len(m.results) {
		return m.results[idx]
	}
	return m.results[len(m.results)-1]
}

func TestRunWithRetryNoRetryOnSuccess(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: true},
		},
	}
	cfg := &config.CheckConfig{
		Name: "test-success",
		Retry: &config.RetryPolicy{
			Count: 2,
			Delay: 10 * time.Millisecond,
		},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Error("expected completed run to be final")
	}
	if !result.Success {
		t.Error("expected success")
	}
	if m.calls != 1 {
		t.Errorf("expected 1 call, got %d", m.calls)
	}
}

func TestRunWithRetryRecordsRetryCount(t *testing.T) {
	// Fails twice, then succeeds on the third call (second retry).
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "boom"},
			{Success: false, Error: "boom"},
			{Success: true},
		},
	}
	cfg := &config.CheckConfig{
		Name:  "test-retry-count",
		Retry: &config.RetryPolicy{Count: 3, Delay: time.Millisecond},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Fatal("expected completed run to be final")
	}
	if !result.Success {
		t.Fatalf("expected eventual success, got error: %s", result.Error)
	}
	if result.Retries != 2 {
		t.Errorf("expected 2 retries recorded, got %d", result.Retries)
	}
	if m.calls != 3 {
		t.Errorf("expected 3 calls, got %d", m.calls)
	}
}

func TestRunWithRetryZeroOnFirstTrySuccess(t *testing.T) {
	m := &mockChecker{results: []*check.Result{{Success: true}}}
	cfg := &config.CheckConfig{
		Name:  "test-no-retry-count",
		Retry: &config.RetryPolicy{Count: 2, Delay: time.Millisecond},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Fatal("expected completed run to be final")
	}
	if result.Retries != 0 {
		t.Errorf("expected 0 retries on first-try success, got %d", result.Retries)
	}
}

func TestRunWithRetryNoConfig(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "connection refused"},
		},
	}
	cfg := &config.CheckConfig{
		Name:  "test-no-retry",
		Retry: nil,
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Error("expected completed run to be final")
	}
	if result.Success {
		t.Error("expected failure")
	}
	if m.calls != 1 {
		t.Errorf("expected 1 call, got %d", m.calls)
	}
}

func TestRunWithRetryEventualSuccess(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "connection refused"},
			{Success: true},
		},
	}
	cfg := &config.CheckConfig{
		Name: "test-eventual-success",
		Retry: &config.RetryPolicy{
			Count: 2,
			Delay: 10 * time.Millisecond,
		},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Fatal("expected completed run to be final")
	}
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
	if m.calls != 2 {
		t.Errorf("expected 2 calls, got %d", m.calls)
	}
}

func TestRunWithRetryAllFail(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "fail 1"},
			{Success: false, Error: "fail 2"},
			{Success: false, Error: "fail 3"},
		},
	}
	cfg := &config.CheckConfig{
		Name: "test-all-fail",
		Retry: &config.RetryPolicy{
			Count: 2,
			Delay: 10 * time.Millisecond,
		},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Fatal("expected retry-exhausted run to be final")
	}
	if result.Success {
		t.Error("expected failure")
	}
	if m.calls != 3 {
		t.Errorf("expected 3 calls (1 original + 2 retries), got %d", m.calls)
	}
}

func TestRunWithRetryExponentialBackoff(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "fail 1"},
			{Success: false, Error: "fail 2"},
			{Success: true},
		},
	}
	cfg := &config.CheckConfig{
		Name: "test-exponential",
		Retry: &config.RetryPolicy{
			Count:   3,
			Delay:   10 * time.Millisecond,
			Backoff: "exponential",
		},
	}

	start := time.Now()
	result, final := RunWithRetry(context.Background(), m, cfg, nil)
	elapsed := time.Since(start)

	if !final {
		t.Fatal("expected completed run to be final")
	}
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
	if m.calls != 3 {
		t.Errorf("expected 3 calls, got %d", m.calls)
	}
	// First retry waits 10ms, second retry waits 20ms (exponential doubling).
	// Total delay should be at least 30ms.
	if elapsed < 30*time.Millisecond {
		t.Errorf("expected at least 30ms for exponential backoff, got %v", elapsed)
	}
}

// TestRunWithRetryCancelledDuringWaitIsNotFinal verifies a shutdown that lands
// while the run is waiting between attempts aborts the sequence instead of
// letting the last failure stand in for a verdict. The returned result must be
// marked non-final so callers discard it rather than publish it.
func TestRunWithRetryCancelledDuringWaitIsNotFinal(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "first attempt failed"},
			{Success: true},
		},
	}
	cfg := &config.CheckConfig{
		Name:  "test-cancel-wait",
		Retry: &config.RetryPolicy{Count: 5, Delay: time.Hour},
	}

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel well after the first attempt but long before the 1h retry wait
	// ends, so the run is cancelled while waiting.
	timer := time.AfterFunc(20*time.Millisecond, cancel)
	defer timer.Stop()

	result, final := RunWithRetry(ctx, m, cfg, nil)

	if final {
		t.Fatal("expected a run cancelled mid-retry-wait to be non-final")
	}
	if m.calls != 1 {
		t.Errorf("expected only the first attempt to run, got %d calls", m.calls)
	}
	if result == nil || result.Success {
		t.Errorf("expected the half-finished first-attempt result to be returned, got %+v", result)
	}
}

// TestRunWithRetryRetryExhaustedIsFinal ensures retries running out is a real
// verdict, distinct from a cancellation.
func TestRunWithRetryRetryExhaustedIsFinal(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{{Success: false, Error: "always down"}},
	}
	cfg := &config.CheckConfig{
		Name:  "test-exhausted-final",
		Retry: &config.RetryPolicy{Count: 2, Delay: 5 * time.Millisecond},
	}

	result, final := RunWithRetry(context.Background(), m, cfg, nil)

	if !final {
		t.Fatal("expected retry-exhausted run to be final")
	}
	if result.Success {
		t.Fatal("expected failure")
	}
	if m.calls != 3 {
		t.Errorf("expected 3 calls, got %d", m.calls)
	}
}

// TestRunWithRetryCancelledAttemptIsNotFinal covers the other cancellation
// path: the context is already cancelled when a retry attempt runs, so the
// attempt's own "failure" (caused by cancellation) must not be published.
func TestRunWithRetryCancelledAttemptIsNotFinal(t *testing.T) {
	m := &mockChecker{
		results: []*check.Result{
			{Success: false, Error: "first attempt failed"},
			{Success: false, Error: "cancelled attempt"},
		},
	}
	cfg := &config.CheckConfig{
		Name:  "test-cancel-attempt",
		Retry: &config.RetryPolicy{Count: 1, Delay: time.Millisecond},
	}

	// Cancel from inside the checker's second call so the run sees a cancelled
	// attempt rather than a cancelled wait.
	cancelHolder := make(chan context.CancelFunc, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancelHolder <- cancel
	raceChecker := &cancelOnSecondCall{inner: m, cancel: cancelHolder}

	result, final := RunWithRetry(ctx, raceChecker, cfg, nil)

	if final {
		t.Fatal("expected a run whose retry attempt was cancelled to be non-final")
	}
	if result == nil {
		t.Fatal("expected the attempt result to be returned")
	}
}

// cancelOnSecondCall cancels the run context from inside the second Run call.
type cancelOnSecondCall struct {
	inner  check.Checker
	cancel chan context.CancelFunc
	calls  int
}

func (c *cancelOnSecondCall) Type() config.CheckType { return c.inner.Type() }

func (c *cancelOnSecondCall) Run(ctx context.Context, cfg *config.CheckConfig, origin *config.Origin) *check.Result {
	res := c.inner.Run(ctx, cfg, origin)
	c.calls++
	if c.calls == 2 {
		if fn := <-c.cancel; fn != nil {
			fn()
			c.cancel <- nil
		}
	}
	return res
}
