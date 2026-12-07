package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testScope(key, path string) idempotencyScope {
	return idempotencyScope{key: key, path: path, method: http.MethodPost}
}

// TestMemoryStore_BeginCompleteReplay covers the stored-state lifecycle:
// first caller starts, completes, then a second caller attaches and replays.
func TestMemoryStore_BeginCompleteReplay(t *testing.T) {
	s := NewMemoryStore()
	scope := testScope("k1", "/api/v1/genieacs/reboot/192.168.1.1")

	entry, started := s.begin(scope)
	require.True(t, started)
	assert.NotNil(t, entry)

	// A second begin while executing attaches instead of starting again.
	entry2, started2 := s.begin(scope)
	assert.False(t, started2)
	assert.Same(t, entry, entry2)

	resp := storedResponse{Status: http.StatusAccepted, Body: []byte(`{"ok":true}`)}
	s.complete(scope, resp)

	got, ok := s.wait(context.Background(), entry2)
	require.True(t, ok)
	assert.Equal(t, http.StatusAccepted, got.Status)
	assert.Equal(t, []byte(`{"ok":true}`), got.Body)
}

// TestMemoryStore_FailReleasesKey proves a failed first execution does not
// pin the key: waiters observe no replay and a subsequent begin re-starts.
func TestMemoryStore_FailReleasesKey(t *testing.T) {
	s := NewMemoryStore()
	scope := testScope("retry-key", "/x")

	entry, started := s.begin(scope)
	require.True(t, started)

	// Concurrent waiter.
	waiterDone := make(chan struct{})
	var waitOK bool
	go func() {
		_, waitOK = s.wait(context.Background(), entry)
		close(waiterDone)
	}()

	s.fail(scope)
	<-waiterDone
	assert.False(t, waitOK, "waiter must not receive a replay after failure")

	// Same key can now be claimed again — the retry genuinely re-dispatches.
	_, startedAgain := s.begin(scope)
	assert.True(t, startedAgain, "failed key must be reusable for a real retry")
}

// TestMemoryStore_ExpiredEntryTreatedAsNew verifies lazy expiry: after the
// TTL elapses, begin starts a fresh execution rather than attaching.
func TestMemoryStore_ExpiredEntryTreatedAsNew(t *testing.T) {
	s := NewMemoryStore()
	s.ttl = 20 * time.Millisecond
	scope := testScope("expiring", "/x")

	entry, started := s.begin(scope)
	require.True(t, started)
	s.complete(scope, storedResponse{Status: http.StatusOK})

	time.Sleep(40 * time.Millisecond)

	entry2, started2 := s.begin(scope)
	assert.True(t, started2, "expired key must start a new request")
	assert.NotSame(t, entry, entry2)
}

// TestMemoryStore_EvictKeepsInFlight ensures periodic cleanup never removes
// an executing entry. The in-flight entry is given a long TTL; a separate
// completed entry carries a short TTL and is the one that gets evicted.
func TestMemoryStore_EvictKeepsInFlight(t *testing.T) {
	s := NewMemoryStore()
	s.ttl = time.Minute
	scope := testScope("in-flight", "/x")

	entry, started := s.begin(scope)
	require.True(t, started)

	// Eviction runs while the entry is still executing.
	s.Evict()

	// Still attached to the same in-flight record.
	entry2, started2 := s.begin(scope)
	assert.False(t, started2)
	assert.Same(t, entry, entry2)

	// A completed, expired entry is evicted.
	s.ttl = time.Millisecond
	doneScope := testScope("done", "/y")
	_, started = s.begin(doneScope)
	require.True(t, started)
	s.complete(doneScope, storedResponse{Status: http.StatusOK})
	time.Sleep(5 * time.Millisecond)
	s.Evict()
	_, started2 = s.begin(doneScope)
	assert.True(t, started2)
}

// TestMemoryStore_WaitContextCanceled checks wait unblocks on ctx cancel.
func TestMemoryStore_WaitContextCanceled(t *testing.T) {
	s := NewMemoryStore()
	scope := testScope("cancel", "/x")
	entry, started := s.begin(scope)
	require.True(t, started)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, ok := s.wait(ctx, entry)
	assert.False(t, ok)
}

// TestIdempotencyMiddlewareReplaysOnHit keeps the original replay contract:
// a sequential retry after completion returns the exact first response and
// never invokes the handler twice.
func TestIdempotencyMiddlewareReplaysOnHit(t *testing.T) {
	store := NewMemoryStore()
	calls := 0
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.Header().Set("X-Custom", "v1")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"n":%d}`, calls)
	})
	h := idempotencyMiddleware(store)(inner)

	req1 := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req1.Header.Set("X-Idempotency-Key", "abc")
	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, req1)
	assert.Equal(t, 201, rr1.Code)
	assert.Equal(t, `{"n":1}`, rr1.Body.String())

	req2 := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req2.Header.Set("X-Idempotency-Key", "abc")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req2)
	assert.Equal(t, 201, rr2.Code)
	assert.Equal(t, `{"n":1}`, rr2.Body.String())
	assert.Equal(t, "v1", rr2.Header().Get("X-Custom"))
	assert.Equal(t, 1, calls, "handler should be called only once")
}

// TestIdempotencyMiddlewareConcurrentSameKey is the core exactly-once
// guarantee: N concurrent requests with the same key dispatch the handler
// exactly once and every caller receives the same response.
func TestIdempotencyMiddlewareConcurrentSameKey(t *testing.T) {
	store := NewMemoryStore()
	var handlerCalls int32
	leaderEntered := make(chan struct{})
	releaseLeader := make(chan struct{})

	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&handlerCalls, 1)
		close(leaderEntered)
		<-releaseLeader // hold the first execution open while retries arrive
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"dispatched":true}`))
	})
	h := idempotencyMiddleware(store)(inner)

	const clients = 12
	var wg sync.WaitGroup
	statuses := make([]int, clients)
	bodies := make([]string, clients)
	wg.Add(clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost,
				"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
			req.Header.Set("X-Idempotency-Key", "concurrent-key")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			statuses[i] = rr.Code
			bodies[i] = rr.Body.String()
		}(i)
	}

	<-leaderEntered
	// Give the waiters time to park on the in-flight entry.
	time.Sleep(50 * time.Millisecond)
	close(releaseLeader)
	wg.Wait()

	assert.Equal(t, int32(1), atomic.LoadInt32(&handlerCalls),
		"the write must be dispatched exactly once despite concurrent retries")
	for i := 0; i < clients; i++ {
		assert.Equal(t, http.StatusAccepted, statuses[i], "client %d status", i)
		assert.Equal(t, `{"dispatched":true}`, bodies[i], "client %d body", i)
	}
}

// TestIdempotencyMiddlewareRetryAfterFailure verifies a 5xx on the first
// attempt releases the key so the same-key retry re-runs the handler and
// can succeed.
func TestIdempotencyMiddlewareRetryAfterFailure(t *testing.T) {
	store := NewMemoryStore()
	var calls int32
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error_code":"INTERNAL_ERROR"}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	h := idempotencyMiddleware(store)(inner)

	// First attempt fails with 5xx.
	req1 := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req1.Header.Set("X-Idempotency-Key", "flaky")
	rr1 := httptest.NewRecorder()
	h.ServeHTTP(rr1, req1)
	require.Equal(t, http.StatusInternalServerError, rr1.Code)

	// Same key retried — handler runs again and this time succeeds.
	req2 := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req2.Header.Set("X-Idempotency-Key", "flaky")
	rr2 := httptest.NewRecorder()
	h.ServeHTTP(rr2, req2)
	assert.Equal(t, http.StatusAccepted, rr2.Code)
	assert.Equal(t, `{"ok":true}`, rr2.Body.String())
	assert.Equal(t, int32(2), atomic.LoadInt32(&calls), "retry after failure must re-dispatch")

	// A third call now replays the successful response without re-dispatch.
	req3 := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req3.Header.Set("X-Idempotency-Key", "flaky")
	rr3 := httptest.NewRecorder()
	h.ServeHTTP(rr3, req3)
	assert.Equal(t, http.StatusAccepted, rr3.Code)
	assert.Equal(t, int32(2), atomic.LoadInt32(&calls))
}

// TestIdempotencyMiddlewareConcurrentRetryAfterLeaderFailure: when the
// leader fails, parked same-key waiters do not replay an error — one of
// them claims the scope and re-runs the handler; total dispatches are
// bounded (leader + at most one successor per release wave).
func TestIdempotencyMiddlewareConcurrentRetryAfterLeaderFailure(t *testing.T) {
	store := NewMemoryStore()
	var calls int32
	firstDone := make(chan struct{})
	releaseFirst := make(chan struct{})

	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			close(firstDone)
			<-releaseFirst
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	h := idempotencyMiddleware(store)(inner)

	const waiters = 6
	var wg sync.WaitGroup
	statuses := make([]int, waiters+1)
	wg.Add(waiters + 1)

	// Leader.
	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", "fail-then-retry")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		statuses[0] = rr.Code
	}()

	<-firstDone
	// Concurrent same-key requests park on the in-flight leader.
	for i := 1; i <= waiters; i++ {
		go func(i int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
			req.Header.Set("X-Idempotency-Key", "fail-then-retry")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			statuses[i] = rr.Code
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(releaseFirst)
	wg.Wait()

	assert.Equal(t, http.StatusBadGateway, statuses[0])
	successCount := 0
	for i := 1; i <= waiters; i++ {
		assert.NotEqual(t, http.StatusBadGateway, statuses[i],
			"waiters must never replay the leader's failure")
		if statuses[i] == http.StatusAccepted {
			successCount++
		}
	}
	assert.Greater(t, successCount, 0, "at least one waiter re-dispatches and succeeds")
	assert.LessOrEqual(t, atomic.LoadInt32(&calls), int32(1+waiters))
}

// TestIdempotencyMiddlewareDifferentScopesNoCrossTalk proves the composite
// scope (key + path + method) isolates requests: same key on different
// device paths, or different keys on the same path, dispatch independently.
func TestIdempotencyMiddlewareDifferentScopesNoCrossTalk(t *testing.T) {
	store := NewMemoryStore()
	var calls int32
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintf(w, `{"path":%q}`, r.URL.Path)
	})
	h := idempotencyMiddleware(store)(inner)

	post := func(key, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", key)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	// Same key, two different device paths — two real dispatches.
	rrA1 := post("shared-key", "/api/v1/genieacs/reboot/192.168.1.10")
	rrA2 := post("shared-key", "/api/v1/genieacs/reboot/192.168.1.20")
	assert.Equal(t, `{"path":"/api/v1/genieacs/reboot/192.168.1.10"}`, rrA1.Body.String())
	assert.Equal(t, `{"path":"/api/v1/genieacs/reboot/192.168.1.20"}`, rrA2.Body.String())

	// Replays stay within their own scope.
	assert.Equal(t, rrA1.Body.String(), post("shared-key",
		"/api/v1/genieacs/reboot/192.168.1.10").Body.String())
	assert.Equal(t, rrA2.Body.String(), post("shared-key",
		"/api/v1/genieacs/reboot/192.168.1.20").Body.String())

	// Different keys on the same path also dispatch independently.
	post("key-one", "/x")
	post("key-two", "/x")

	assert.Equal(t, int32(4), atomic.LoadInt32(&calls),
		"distinct scopes must never share an idempotency record")
}

func TestIdempotencyMiddlewareBypassesGET(t *testing.T) {
	store := NewMemoryStore()
	calls := 0
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(200)
	})
	h := idempotencyMiddleware(store)(inner)

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("X-Idempotency-Key", "abc")
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	assert.Equal(t, 3, calls)
}

func TestIdempotencyMiddlewareNoKeyBypass(t *testing.T) {
	store := NewMemoryStore()
	calls := 0
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(200)
	})
	h := idempotencyMiddleware(store)(inner)

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	assert.Equal(t, 3, calls)
}

// TestIdempotencyMiddlewareSkipsServerErrors preserves the prior policy:
// sequential 5xx responses are not cached.
func TestIdempotencyMiddlewareSkipsServerErrors(t *testing.T) {
	store := NewMemoryStore()
	calls := 0
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusInternalServerError)
	})
	h := idempotencyMiddleware(store)(inner)

	req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req.Header.Set("X-Idempotency-Key", "abc")
	h.ServeHTTP(httptest.NewRecorder(), req)
	h.ServeHTTP(httptest.NewRecorder(), req)
	assert.Equal(t, 2, calls)
}

// TestIdempotencyMiddlewareClientErrorIsReplayed: 4xx outcomes ARE cached —
// a malformed request with the same key must not repeatedly hit the device.
func TestIdempotencyMiddlewareClientErrorIsReplayed(t *testing.T) {
	store := NewMemoryStore()
	var calls int32
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		sendError(w, r, http.StatusBadRequest, ErrCodeValidation, "bad input")
	})
	h := idempotencyMiddleware(store)(inner)

	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", "client-err")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	rr1 := do()
	rr2 := do()
	assert.Equal(t, http.StatusBadRequest, rr1.Code)
	assert.Equal(t, rr1.Body.String(), rr2.Body.String())
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

// TestMemoryStore_CompleteAndFailUnknownScopeAreNoOps covers the defensive
// branches where a completion/failure arrives for a scope the store no
// longer holds — neither call may panic.
func TestMemoryStore_CompleteAndFailUnknownScopeAreNoOps(t *testing.T) {
	s := NewMemoryStore()
	unknown := testScope("ghost", "/x")
	assert.NotPanics(t, func() {
		s.complete(unknown, storedResponse{Status: http.StatusOK})
		s.fail(unknown)
	})
}

// TestCaptureResponseWriter_DuplicateWriteHeaderIgnored ensures a handler
// that calls WriteHeader twice still records only the first status.
func TestCaptureResponseWriter_DuplicateWriteHeaderIgnored(t *testing.T) {
	c := &captureResponseWriter{ResponseWriter: httptest.NewRecorder()}
	c.WriteHeader(http.StatusTeapot)
	c.WriteHeader(http.StatusAccepted) // must be ignored
	assert.Equal(t, http.StatusTeapot, c.status)
	_, err := c.Write([]byte("body"))
	require.NoError(t, err)
	assert.Equal(t, []byte("body"), c.buf.Bytes())
}

// TestIdempotencyMiddlewareNilStoreBypasses guards the nil-store branch.
func TestIdempotencyMiddlewareNilStoreBypasses(t *testing.T) {
	calls := 0
	h := idempotencyMiddleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusAccepted)
	}))
	req := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	req.Header.Set("X-Idempotency-Key", "ignored")
	h.ServeHTTP(httptest.NewRecorder(), req)
	assert.Equal(t, 1, calls)
}

// TestBuildIdempotencyScope pins the composite-scope contract.
func TestBuildIdempotencyScope(t *testing.T) {
	mk := func(method, path, key string) idempotencyScope {
		req := httptest.NewRequest(method, path, nil)
		return buildIdempotencyScope(req, key)
	}
	base := mk(http.MethodPost, "/api/v1/genieacs/reboot/192.168.1.10", "k")
	assert.Equal(t, base, mk(http.MethodPost, "/api/v1/genieacs/reboot/192.168.1.10", "k"))
	assert.NotEqual(t, base, mk(http.MethodPost, "/api/v1/genieacs/reboot/192.168.1.20", "k"),
		"different device path must produce a different scope")
	assert.NotEqual(t, base, mk(http.MethodPut, "/api/v1/genieacs/reboot/192.168.1.10", "k"),
		"different method must produce a different scope")
	assert.NotEqual(t, base, mk(http.MethodPost, "/api/v1/genieacs/reboot/192.168.1.10", "other"),
		"different key must produce a different scope")
}
