package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/adhocore/gronx"
	"github.com/jesseheady/technician/internal/check"
	"github.com/jesseheady/technician/internal/config"
	"github.com/jesseheady/technician/internal/metrics"
)

type ProberRegistry struct {
	mu       sync.RWMutex
	checkers map[config.CheckType]check.Checker
}

func NewCheckerRegistry() *ProberRegistry {
	return &ProberRegistry{
		checkers: make(map[config.CheckType]check.Checker),
	}
}

func (r *ProberRegistry) Register(p check.Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkers[p.Type()] = p
}

func (r *ProberRegistry) RegisterMap(checkers map[config.CheckType]check.Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for t, p := range checkers {
		r.checkers[t] = p
	}
}

func (r *ProberRegistry) Get(t config.CheckType) check.Checker {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.checkers[t]
}

type Scheduler struct {
	cfg      *config.Config
	checks   []config.CheckConfig
	registry *ProberRegistry
	origin   *config.Origin
	results  chan *check.Result
	wg       sync.WaitGroup // tracks per-check loops and one-shot startup runs

	// runCtx bounds execution of individual checks (probes and retry waits).
	// stopCh stops the loops from scheduling new runs without touching a check
	// that is already in flight, so a shutdown can first give retries a grace
	// period and only then cancel the stragglers.
	runCtx    context.Context
	cancelRun context.CancelFunc
	stopCh    chan struct{}
	stopOnce  sync.Once
}

func New(cfg *config.Config, checks []config.CheckConfig, registry *ProberRegistry, originID string) *Scheduler {
	runCtx, cancelRun := context.WithCancel(context.Background())
	return &Scheduler{
		cfg:       cfg,
		checks:    checks,
		registry:  registry,
		origin:    cfg.ResolveOrigin(originID),
		results:   make(chan *check.Result, 100),
		stopCh:    make(chan struct{}),
		runCtx:    runCtx,
		cancelRun: cancelRun,
	}
}

func (s *Scheduler) Start(ctx context.Context) error {
	// Rebind the run context to the parent's, so parent cancellation aborts
	// in-flight checks immediately. The worker's graceful path goes through Stop
	// instead, which stops new runs first and lets in-flight retries finish
	// within a grace period.
	parentRunCtx, cancelRun := context.WithCancel(ctx)
	previousCancel := s.cancelRun
	s.runCtx = parentRunCtx
	s.cancelRun = func() {
		previousCancel() // releases the placeholder context from New
		cancelRun()
	}

	for i := range s.checks {
		pc := s.checks[i]

		checker := s.registry.Get(pc.Type)
		if checker == nil {
			slog.Warn("No checker registered for type, skipping", "type", pc.Type, "name", pc.Name)
			continue
		}

		if !gronx.IsValid(pc.Schedule) {
			slog.Error("Invalid schedule, skipping", "name", pc.Name, "schedule", pc.Schedule)
			continue
		}

		staggerDelay := ComputeStagger(pc.Name, s.origin)
		if staggerDelay > 0 {
			slog.Info("Staggering check", "name", pc.Name, "delay", staggerDelay)
		}

		s.wg.Add(1)
		go s.runLoop(checker, pc, staggerDelay)
		slog.Info("Scheduled check", "name", pc.Name, "type", pc.Type, "schedule", pc.Schedule)
	}

	// Run every check once immediately so the status page, metrics, and alert
	// rules have data within seconds of boot instead of waiting up to a full
	// interval for the first scheduled tick (matters most for long-interval
	// checks like cert/domain expiry). Runs are staggered and happen in the
	// background, so Start does not block on slow checks.
	s.runInitial()

	go func() {
		<-ctx.Done()
		slog.Info("Stopping scheduler")
		// Parent cancellation aborts in-flight checks; no grace on this path.
		s.Stop(0)
	}()

	return nil
}

// Stop ends scheduling and drains the check loops. Checks already in flight
// (including one waiting between retry attempts) get up to grace to finish and
// publish their final result; when the grace period expires the remaining runs
// are cancelled and any result they were building is discarded rather than
// published as a half-finished verdict. Stop closes the results channel when
// every check goroutine has exited, so the caller can drain it fully.
//
// Safe to call more than once and concurrently with parent-context
// cancellation; the first call wins.
func (s *Scheduler) Stop(grace time.Duration) {
	s.stopOnce.Do(func() {
		// Stop loops from starting new runs. An execution that has already
		// begun keeps its run context for now.
		close(s.stopCh)

		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()

		if grace > 0 {
			select {
			case <-done:
			case <-time.After(grace):
				slog.Warn("Shutdown grace elapsed, cancelling in-flight checks", "grace", grace)
				s.cancelRun()
				<-done
			}
		} else {
			s.cancelRun()
			<-done
		}

		// Idempotent; guarantees no execution can still be inside a run if a
		// checker ignored the earlier signal, before the channel closes.
		s.cancelRun()
		close(s.results)
	})
}

// stopping reports whether Stop has begun, so a loop that woke from its timer
// does not start one more run.
func (s *Scheduler) stopping() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

// runLoop drives a single check on its cron schedule until shutdown begins.
// We own the loop (no external cron library): each iteration computes the next
// matching time with gronx and waits for it. The check runs synchronously, so a
// slow run can only delay or skip the next tick for that one check, never pile
// up overlapping runs of itself.
func (s *Scheduler) runLoop(checker check.Checker, cfg config.CheckConfig, stagger time.Duration) {
	defer s.wg.Done()
	for {
		next, err := gronx.NextTick(cfg.Schedule, false)
		if err != nil {
			slog.Error("Failed to compute next tick, stopping check loop", "name", cfg.Name, "schedule", cfg.Schedule, "error", err)
			return
		}

		timer := time.NewTimer(time.Until(next))
		select {
		case <-s.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}

		// Stagger spreads check starts within the tick window across origins to
		// avoid a thundering herd; skip the run if shutdown begins mid-stagger.
		if stagger > 0 {
			select {
			case <-s.stopCh:
				return
			case <-time.After(stagger):
			}
		}

		if s.stopping() {
			return
		}
		slog.Debug("Running check", "name", cfg.Name, "type", cfg.Type)
		s.execute(checker, &cfg)
	}
}

// execute runs a single check (with retry), annotates the result, records
// metrics, and publishes it. Shared by the recurring cron job and the
// one-shot startup run so both paths behave identically.
//
// Only the final result of a run is published: a run that is cancelled while
// waiting between retries (shutdown) produces no result at all, so the status
// page, budget evaluation, and notifications never see an intermediate failure
// or a half-finished verdict.
func (s *Scheduler) execute(checker check.Checker, cfg *config.CheckConfig) {
	result, final := RunWithRetry(s.runCtx, checker, cfg, s.origin)
	if !final {
		slog.Info("Discarding cancelled check run (shutdown)", "name", cfg.Name)
		return
	}
	result.Group = cfg.Group
	result.Target = cfg.Target()

	// Degraded is judged on the final result's own latency. A retry that
	// succeeded is measured by that attempt's duration, not the first failure,
	// and the retry count never changes the latency yardstick (ICMP stays on
	// its per-probe average).
	if cfg.DegradedAfter > 0 && result.Success && result.DegradedLatency() > cfg.DegradedAfter {
		result.Degraded = true
	}

	metrics.RecordResult(result)
	select {
	case s.results <- result:
	default:
		slog.Warn("Result channel full, dropping result", "name", cfg.Name)
	}
}

// runInitial executes every check once on startup, each after its stagger
// delay, in the background. The schedule loops run independently; a check may
// therefore run once here and again on its first scheduled tick, which is
// harmless for these read-only probes. Runs are WaitGroup-tracked so shutdown
// waits for them before closing the results channel.
func (s *Scheduler) runInitial() {
	for i := range s.checks {
		checker := s.registry.Get(s.checks[i].Type)
		if checker == nil {
			continue // already warned about during schedule registration
		}
		checkCfg := s.checks[i] // capture for closure
		delay := ComputeStagger(checkCfg.Name, s.origin)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if delay > 0 {
				select {
				case <-s.stopCh:
					return
				case <-time.After(delay):
				}
			}
			slog.Debug("Running initial check", "name", checkCfg.Name, "type", checkCfg.Type)
			s.execute(checker, &checkCfg)
		}()
	}
}

func (s *Scheduler) Results() <-chan *check.Result {
	return s.results
}

// RunWithRetry runs a check, then applies the check's retry policy while the
// check fails. It returns only after the run has a final verdict: either the
// last attempt's result once retries are exhausted, or a success that ended
// the sequence early. Intermediate failures never leave this function.
//
// A context cancellation during a retry wait aborts the sequence: the
// half-finished result is returned with Final false so callers drop it instead
// of pushing a failure that was never actually concluded.
//
// The scheduler and `technician validate` both call it, so a check behaves the
// same way in production and in CI.
func RunWithRetry(ctx context.Context, checker check.Checker, cfg *config.CheckConfig, origin *config.Origin) (result *check.Result, final bool) {
	result = checker.Run(ctx, cfg, origin)
	if !result.Success && ctx.Err() != nil {
		// The attempt was cut short by shutdown, not concluded on its own. Its
		// failure is an artifact of cancellation, so it is not a verdict.
		return result, false
	}
	if result.Success || cfg.Retry == nil || cfg.Retry.Count <= 0 {
		return result, true
	}

	delay := cfg.Retry.Delay
	if delay == 0 {
		delay = 1 * time.Second
	}

	for attempt := 1; attempt <= cfg.Retry.Count; attempt++ {
		slog.Info("Retrying check", "name", cfg.Name, "attempt", attempt, "delay", delay)

		select {
		case <-ctx.Done():
			return result, false
		case <-time.After(delay):
		}

		result = checker.Run(ctx, cfg, origin)
		result.Retries = attempt
		if result.Success {
			return result, true
		}

		// A cancelled retry attempt is not a verdict: the check never got to
		// finish, so do not let its failure stand in for the final result.
		if ctx.Err() != nil {
			return result, false
		}

		// Scale delay for next attempt
		switch cfg.Retry.Backoff {
		case "exponential":
			delay *= 2
		case "linear":
			delay += cfg.Retry.Delay
		}
	}

	return result, true
}
