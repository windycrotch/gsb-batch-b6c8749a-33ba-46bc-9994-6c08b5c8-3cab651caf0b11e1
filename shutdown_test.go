package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- shutdownManager unit tests ---

func TestShutdownManager_BeginRejectedAfterDrainStarts(t *testing.T) {
	mgr := newShutdownManager(time.Second)

	require.True(t, mgr.Begin(), "admission before drain must succeed")
	assert.Equal(t, int64(1), mgr.ActiveCount())

	mgr.BeginShutdown()
	assert.True(t, mgr.IsShuttingDown())
	assert.False(t, mgr.Begin(), "admission after drain starts must be rejected")

	mgr.End()
	assert.Equal(t, int64(0), mgr.ActiveCount())
}

// TestShutdownManager_WaitReturnsTrueWhenDrained: accepted work finishes
// inside the grace period and Wait reports a clean drain.
func TestShutdownManager_WaitReturnsTrueWhenDrained(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	require.True(t, mgr.Begin())
	mgr.BeginShutdown()

	go func() {
		time.Sleep(30 * time.Millisecond)
		mgr.End()
	}()

	start := time.Now()
	drained := mgr.Wait()
	assert.True(t, drained)
	assert.Less(t, time.Since(start), time.Second)
}

// TestShutdownManager_WaitReturnsFalseOnGraceExpiry: work that outlives the
// grace period makes Wait report false — the process must not pretend the
// write completed.
func TestShutdownManager_WaitReturnsFalseOnGraceExpiry(t *testing.T) {
	mgr := newShutdownManager(60 * time.Millisecond)
	require.True(t, mgr.Begin())
	mgr.BeginShutdown()

	start := time.Now()
	drained := mgr.Wait()
	assert.False(t, drained)
	assert.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)

	mgr.End() // cleanup so the WaitGroup does not leak
}

func TestShutdownManager_BeginShutdownIdempotent(t *testing.T) {
	mgr := newShutdownManager(time.Second)
	mgr.BeginShutdown()
	first := mgr.Deadline()
	time.Sleep(10 * time.Millisecond)
	mgr.BeginShutdown()
	assert.Equal(t, first, mgr.Deadline(), "repeated BeginShutdown must not move the deadline")
}

func TestLoadShutdownGracePeriod(t *testing.T) {
	t.Setenv(EnvShutdownGracePeriod, "7")
	assert.Equal(t, 7*time.Second, loadShutdownGracePeriod())

	t.Setenv(EnvShutdownGracePeriod, "not-a-number")
	assert.Equal(t, DefaultShutdownGracePeriod, loadShutdownGracePeriod())

	t.Setenv(EnvShutdownGracePeriod, "0")
	assert.Equal(t, DefaultShutdownGracePeriod, loadShutdownGracePeriod())
}

// --- middleware tests ---

// newDrainRouter builds a minimal chi-like chain exercising the shutdown
// middlewares around a controllable write handler and an always-open read.
func newDrainRouter(mgr *shutdownManager, handler http.HandlerFunc) http.Handler {
	chain := func(h http.Handler) http.Handler {
		return shutdownMiddleware(mgr)(inFlightTrackerMiddleware(mgr)(h))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/write", chain(handler))
	return mux
}

// TestShutdownMiddleware_NewWriteGets503Envelope verifies the exact contract:
// 503 status plus the standard error envelope with error_code and request_id.
func TestShutdownMiddleware_NewWriteGets503Envelope(t *testing.T) {
	mgr := newShutdownManager(time.Second)
	handlerCalled := make(chan struct{}, 1)
	router := newDrainRouter(mgr, func(w http.ResponseWriter, _ *http.Request) {
		handlerCalled <- struct{}{}
		w.WriteHeader(http.StatusAccepted)
	})

	mgr.BeginShutdown()

	req := httptest.NewRequest(http.MethodPost, "/write", strings.NewReader("{}"))
	req = req.WithContext(WithRequestID(req.Context(), "req-drain-123"))
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	require.Equal(t, http.StatusServiceUnavailable, rr.Code)
	assert.Equal(t, "close", rr.Header().Get("Connection"))

	var envelope Response
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &envelope))
	assert.Equal(t, http.StatusServiceUnavailable, envelope.Code)
	assert.Equal(t, ErrCodeServiceUnavailable, envelope.ErrorCode)
	assert.Equal(t, "req-drain-123", envelope.RequestID,
		"503 during drain must keep using the standard error envelope with request_id")
	select {
	case <-handlerCalled:
		t.Fatal("handler must never run for a write admitted after drain started")
	default:
	}
}

// TestShutdownMiddleware_ReadsStayAvailableDuringDrain: health checks and
// other GETs must keep working while writes are rejected.
func TestShutdownMiddleware_ReadsStayAvailableDuringDrain(t *testing.T) {
	mgr := newShutdownManager(time.Second)
	router := newDrainRouter(mgr, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	mgr.BeginShutdown()

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)
}

// TestShutdownMiddleware_InFlightWriteCompletes is the drain happy path:
// a write accepted before the signal runs to completion and returns its
// real result even though BeginShutdown fires while it is executing.
func TestShutdownMiddleware_InFlightWriteCompletes(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	handlerStarted := make(chan struct{})
	release := make(chan struct{})
	router := newDrainRouter(mgr, func(w http.ResponseWriter, _ *http.Request) {
		close(handlerStarted)
		<-release
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"real":"result"}`))
	})

	result := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/write", strings.NewReader("{}"))
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		result <- rr
	}()

	<-handlerStarted
	// Drain starts while the write is still in flight.
	mgr.BeginShutdown()

	// A brand-new write is rejected meanwhile.
	newReq := httptest.NewRequest(http.MethodPost, "/write", strings.NewReader("{}"))
	newRR := httptest.NewRecorder()
	router.ServeHTTP(newRR, newReq)
	assert.Equal(t, http.StatusServiceUnavailable, newRR.Code)

	// The accepted write finishes for real.
	close(release)
	select {
	case rr := <-result:
		assert.Equal(t, http.StatusAccepted, rr.Code)
		assert.Equal(t, `{"real":"result"}`, rr.Body.String())
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight write did not complete")
	}

	// Drain accounting returns to zero.
	assert.Eventually(t, func() bool { return mgr.ActiveCount() == 0 },
		time.Second, 10*time.Millisecond)
	assert.True(t, mgr.Wait())
}

// TestShutdownMiddleware_GraceExpiryDoesNotFakeSuccess uses a manager with
// a tiny grace period and a handler still running when it elapses: Wait
// reports false so the caller (runServer) exits rather than claiming success.
func TestShutdownMiddleware_GraceExpiryDoesNotFakeSuccess(t *testing.T) {
	mgr := newShutdownManager(40 * time.Millisecond)
	handlerStarted := make(chan struct{})
	release := make(chan struct{})
	router := newDrainRouter(mgr, func(w http.ResponseWriter, _ *http.Request) {
		close(handlerStarted)
		<-release
		w.WriteHeader(http.StatusAccepted)
	})

	go func() {
		req := httptest.NewRequest(http.MethodPost, "/write", strings.NewReader("{}"))
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
	}()

	<-handlerStarted
	mgr.BeginShutdown()
	assert.False(t, mgr.Wait(), "expired grace period must be reported, not a fake success")
	close(release)
	assert.Eventually(t, func() bool { return mgr.ActiveCount() == 0 },
		time.Second, 10*time.Millisecond)
}

// TestShutdownMiddleware_ConcurrentWritesTracked makes sure Begin/End
// accounting is race-free under concurrent traffic.
func TestShutdownMiddleware_ConcurrentWritesTracked(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	router := newDrainRouter(mgr, func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
	})

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/write", strings.NewReader("{}"))
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusAccepted, rr.Code)
		}()
	}
	wg.Wait()
	assert.Equal(t, int64(0), mgr.ActiveCount())
}

// TestNewShutdownManager_DefaultsNonPositiveGrace covers the fallback branch.
func TestNewShutdownManager_DefaultsNonPositiveGrace(t *testing.T) {
	mgr := newShutdownManager(0)
	assert.Equal(t, DefaultShutdownGracePeriod, mgr.gracePeriod)
	mgr = newShutdownManager(-time.Second)
	assert.Equal(t, DefaultShutdownGracePeriod, mgr.gracePeriod)
}

// TestShutdownManager_BeginRaceAgainstShutdown exercises the post-Add
// recheck: requests that lose the admission race are rolled back cleanly.
func TestShutdownManager_BeginRaceAgainstShutdown(t *testing.T) {
	mgr := newShutdownManager(time.Second)
	mgr.BeginShutdown()
	for i := 0; i < 10; i++ {
		assert.False(t, mgr.Begin(), "no admission once drain mode is active")
	}
	assert.Equal(t, int64(0), mgr.ActiveCount(), "rejected begins must not leak counters")
}

// TestInFlightTrackerMiddleware_ReadsAreUntracked makes sure GETs never
// touch the wait group while writes do.
func TestInFlightTrackerMiddleware_ReadsAreUntracked(t *testing.T) {
	mgr := newShutdownManager(time.Second)
	h := inFlightTrackerMiddleware(mgr)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	getReq := httptest.NewRequest(http.MethodGet, "/x", nil)
	h.ServeHTTP(httptest.NewRecorder(), getReq)
	assert.Equal(t, int64(0), mgr.ActiveCount(), "reads must not be tracked")
	assert.True(t, mgr.Wait(), "no tracked writes means drain is immediately clean")
}
