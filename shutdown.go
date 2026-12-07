package main

import (
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.uber.org/zap"
)

// shutdownNotify registers the process signals that trigger graceful
// shutdown and returns the signal channel plus a deregistration function.
// It is a package-level seam: production wires the real OS signal channel,
// while tests replace it with a controllable channel because self-sent
// SIGINT/SIGTERM cannot be delivered on Windows. The production signal set
// (SIGINT + SIGTERM) is unchanged.
var shutdownNotify = func() (<-chan os.Signal, func()) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	return ch, func() { signal.Stop(ch) }
}

// withTestShutdownSignal swaps the shutdown seam for a test-controlled
// channel and returns a trigger plus a restore func. Callers fire
// trigger(sig) instead of signaling the process, then defer the restore.
// The restore stops the relay goroutine, so repeated server runs in one
// test process do not accumulate parked goroutines.
func withTestShutdownSignal() (trigger func(os.Signal), restore func()) {
	ch := make(chan os.Signal, 1)
	done := make(chan struct{})
	var stopOnce sync.Once
	orig := shutdownNotify
	shutdownNotify = func() (<-chan os.Signal, func()) {
		relay := make(chan os.Signal, 1)
		go func() {
			for {
				select {
				case sig := <-ch:
					select {
					case relay <- sig:
					default:
					}
				case <-done:
					return
				}
			}
		}()
		return relay, func() { shutdownNotify = orig }
	}
	return func(sig os.Signal) { ch <- sig },
		func() {
			stopOnce.Do(func() { close(done) })
			shutdownNotify = orig
		}
}

// DefaultShutdownGracePeriod bounds how long an accepted write request may
// keep running after SIGTERM before the process exits anyway. It must stay
// below the orchestrator's terminationGracePeriodSeconds.
const DefaultShutdownGracePeriod = 25 * time.Second

// EnvShutdownGracePeriod lets deployments tune the drain window to match
// their pod terminationGracePeriodSeconds (e.g. k8s, where the grace period
// must be shorter than the SIGKILL deadline).
const EnvShutdownGracePeriod = "SHUTDOWN_GRACE_PERIOD_SECONDS"

// shutdownManager coordinates request draining on SIGTERM.
//
// Lifecycle:
//
//  1. Normal serving: Begin() on every write request increments inFlight.
//  2. BeginShutdown(): flips the shutting-down flag; shutdown middleware
//     starts rejecting NEW write requests with 503 (standard error
//     envelope) while reads and health probes stay available.
//  3. Wait(): blocks until every already-accepted write completes or the
//     grace period elapses. Requests that finish in time return their real
//     result; anything still running when the deadline hits gets its
//     request context canceled and the client receives 503 — never a fake
//     success.
type shutdownManager struct {
	shuttingDown atomic.Bool
	inFlight     sync.WaitGroup
	active       atomic.Int64
	gracePeriod  time.Duration

	deadlineMu sync.RWMutex
	deadline   time.Time
}

// newShutdownManager builds a manager with the given grace period.
func newShutdownManager(gracePeriod time.Duration) *shutdownManager {
	if gracePeriod <= 0 {
		gracePeriod = DefaultShutdownGracePeriod
	}
	return &shutdownManager{gracePeriod: gracePeriod}
}

// loadShutdownGracePeriod parses SHUTDOWN_GRACE_PERIOD_SECONDS, falling
// back to DefaultShutdownGracePeriod on missing/invalid/non-positive input.
func loadShutdownGracePeriod() time.Duration {
	raw := getEnv(EnvShutdownGracePeriod, "")
	if raw == "" {
		return DefaultShutdownGracePeriod
	}
	seconds, err := time.ParseDuration(raw + "s")
	if err != nil || seconds <= 0 {
		logger.Warn("Invalid shutdown grace period, using default",
			zap.String(EnvShutdownGracePeriod, raw),
			zap.Duration("default", DefaultShutdownGracePeriod))
		return DefaultShutdownGracePeriod
	}
	return seconds
}

// IsShuttingDown reports whether drain mode is active.
func (m *shutdownManager) IsShuttingDown() bool {
	return m.shuttingDown.Load()
}

// Begin registers an accepted write request. It returns false when drain
// mode is already active so the caller can reject the request with 503
// instead of admitting work that could not be drained.
func (m *shutdownManager) Begin() bool {
	if m.shuttingDown.Load() {
		return false
	}
	m.inFlight.Add(1)
	m.active.Add(1)
	// Re-check after incrementing: BeginShutdown could have run between the
	// flag check and Add. If so, roll back and refuse so no request is
	// admitted after draining starts.
	if m.shuttingDown.Load() {
		m.inFlight.Done()
		m.active.Add(-1)
		return false
	}
	return true
}

// End deregisters a completed write request.
func (m *shutdownManager) End() {
	m.active.Add(-1)
	m.inFlight.Done()
}

// ActiveCount returns the number of write requests currently in flight.
func (m *shutdownManager) ActiveCount() int64 {
	return m.active.Load()
}

// BeginShutdown flips the service into drain mode. Idempotent — only the
// first call sets the deadline.
func (m *shutdownManager) BeginShutdown() {
	if m.shuttingDown.CompareAndSwap(false, true) {
		m.deadlineMu.Lock()
		m.deadline = time.Now().Add(m.gracePeriod)
		m.deadlineMu.Unlock()
		logger.Info("Drain mode activated: rejecting new write requests",
			zap.Duration("grace_period", m.gracePeriod))
	}
}

// Deadline returns the drain deadline, zero time before BeginShutdown.
func (m *shutdownManager) Deadline() time.Time {
	m.deadlineMu.RLock()
	defer m.deadlineMu.RUnlock()
	return m.deadline
}

// Wait blocks until all in-flight writes finish or the grace period
// elapses. It returns true when draining completed within the grace period
// and false when the deadline was reached with work still running.
func (m *shutdownManager) Wait() bool {
	done := make(chan struct{})
	go func() {
		m.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
		logger.Info("Drain completed: all in-flight writes finished")
		return true
	case <-time.After(m.gracePeriod):
		logger.Warn("Drain grace period elapsed with writes still in flight",
			zap.Duration("grace_period", m.gracePeriod),
			zap.Int64("still_active", m.active.Load()))
		return false
	}
}

// shutdownMiddleware enforces the drain contract:
//
//   - Read methods (GET/HEAD/OPTIONS) always pass through — operators and
//     probes must keep observing the service during rollout.
//   - Write methods arriving after BeginShutdown get 503 with the standard
//     error envelope (error_code + request_id), never a handler execution.
//   - Writes admitted before the signal are tracked by Begin/End and run to
//     completion under the grace period.
//
// It must wrap the idempotency middleware so a retried write cannot
// bypass draining via a cached replay decision — although replaying an
// already-completed response is harmless, rejecting at the boundary keeps
// "no new write work during drain" unambiguous.
func shutdownMiddleware(mgr *shutdownManager) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !isWriteMethod(r.Method) || !mgr.IsShuttingDown() {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Connection", "close")
			sendError(w, r, http.StatusServiceUnavailable, ErrCodeServiceUnavailable,
				"service is shutting down; retry the request against another instance")
		})
	}
}

// inFlightTrackerMiddleware pairs each admitted write with Begin/End so
// shutdownManager.Wait can drain exactly the requests that were accepted.
// Reads are untracked: they do not mutate devices and need no draining.
func inFlightTrackerMiddleware(mgr *shutdownManager) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !isWriteMethod(r.Method) {
				next.ServeHTTP(w, r)
				return
			}
			if !mgr.Begin() {
				// Lost the admission race with BeginShutdown.
				w.Header().Set("Connection", "close")
				sendError(w, r, http.StatusServiceUnavailable, ErrCodeServiceUnavailable,
					"service is shutting down; retry the request against another instance")
				return
			}
			defer mgr.End()
			next.ServeHTTP(w, r)
		})
	}
}
