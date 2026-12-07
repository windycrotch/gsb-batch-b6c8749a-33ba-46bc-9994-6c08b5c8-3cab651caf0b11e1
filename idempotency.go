package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

// IdempotencyTTL is the default cache lifetime for idempotency-key results.
// Set to 7 days to match the NATS COMMANDS retention window — any saga retry
// arriving within that window will receive the cached response.
const IdempotencyTTL = 7 * 24 * time.Hour

// idempotencyHeader is the HTTP header clients send to deduplicate retried writes.
const idempotencyHeader = "X-Idempotency-Key"

// idempotencyState distinguishes a first execution still in flight from a
// finished one. A key must never be permanently occupied by a failed attempt.
type idempotencyState int

const (
	stateExecuting idempotencyState = iota
	stateCompleted
)

// idempotencyEntry is the full lifecycle record for one dedupe scope.
//
//	stateExecuting: the first caller is running the handler; concurrent
//	                same-scope callers block on done and replay its result.
//	stateCompleted: the first call finished; response holds the exact
//	                status/headers/body to replay until ExpiresAt.
//
// A failed attempt (5xx, or any error the policy chooses not to cache) is
// deleted rather than stored, so the next same-key request re-executes.
type idempotencyEntry struct {
	state     idempotencyState
	done      chan struct{} // closed once the first execution finishes
	response  storedResponse
	ExpiresAt time.Time
}

// storedResponse snapshots a response for replay on idempotent retries.
type storedResponse struct {
	Status    int
	Header    http.Header
	Body      []byte
	ExpiresAt time.Time
}

// idempotencyScope is the composite dedupe key. Two requests only share an
// idempotency record when the client key, target path and HTTP method all
// match, so the same X-Idempotency-Key reused on a different device/path
// (or a different verb) can never replay an unrelated response.
type idempotencyScope struct {
	key    string
	path   string
	method string
}

// MemoryStore is a thread-safe in-process store for idempotent request
// replay, including in-flight request coalescing. It does NOT survive
// restarts or share across replicas; billing-agent v2 deployments that
// need cross-instance dedupe should migrate to a Redis-backed store.
type MemoryStore struct {
	mu      sync.Mutex
	entries map[idempotencyScope]*idempotencyEntry
	ttl     time.Duration
}

// NewMemoryStore returns an initialized in-memory idempotency store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries: make(map[idempotencyScope]*idempotencyEntry),
		ttl:     IdempotencyTTL,
	}
}

// begin claims a scope for a first execution or attaches the caller to an
// existing record.
//
//   - entry == nil, started == true: caller won the race and must run the
//     handler, then call complete() / fail().
//   - entry != nil, started == false: an in-flight or completed record
//     already exists; the caller waits on entry.done and replays.
//
// Expired records are evicted lazily here, so a key reused after its TTL
// is treated as a brand-new request.
func (m *MemoryStore) begin(scope idempotencyScope) (entry *idempotencyEntry, started bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.entries[scope]; ok && !time.Now().After(existing.ExpiresAt) {
		return existing, false
	}
	delete(m.entries, scope) // drop any expired record
	fresh := &idempotencyEntry{
		state:     stateExecuting,
		done:      make(chan struct{}),
		ExpiresAt: time.Now().Add(m.ttl),
	}
	m.entries[scope] = fresh
	return fresh, true
}

// complete publishes a finished response and unblocks waiters.
func (m *MemoryStore) complete(scope idempotencyScope, resp storedResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[scope]
	if !ok {
		return
	}
	entry.state = stateCompleted
	entry.response = resp
	close(entry.done)
}

// fail releases a scope after a non-cacheable outcome so the same key can
// be retried and genuinely re-dispatched. All concurrent waiters are
// unblocked first and told there is no replay.
func (m *MemoryStore) fail(scope idempotencyScope) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[scope]
	if !ok {
		return
	}
	delete(m.entries, scope)
	close(entry.done)
}

// wait blocks until the first execution for a scope finishes or ctx is
// canceled. Returns the completed entry (which may have been released by
// fail()) and whether a replayable response exists.
func (m *MemoryStore) wait(ctx context.Context, entry *idempotencyEntry) (storedResponse, bool) {
	select {
	case <-entry.done:
	case <-ctx.Done():
		return storedResponse{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry.state != stateCompleted {
		return storedResponse{}, false // leader failed and released the scope
	}
	if time.Now().After(entry.ExpiresAt) {
		return storedResponse{}, false
	}
	return entry.response, true
}

// Evict removes stale entries, but never an in-flight execution: an
// executing entry owns an active request and must survive periodic
// cleanup so concurrent retries keep coalescing onto it.
func (m *MemoryStore) Evict() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for scope, entry := range m.entries {
		if entry.state == stateCompleted && now.After(entry.ExpiresAt) {
			delete(m.entries, scope)
		}
	}
}

// defaultIdempotencyStore is the package-level store wired from server.go at startup.
var defaultIdempotencyStore = NewMemoryStore()

// captureResponseWriter buffers the response body so it can be cached after the
// downstream handler writes it. Preserves status code and headers.
type captureResponseWriter struct {
	http.ResponseWriter
	status int
	buf    bytes.Buffer
	wrote  bool
}

func (c *captureResponseWriter) WriteHeader(code int) {
	if c.wrote {
		return
	}
	c.wrote = true
	c.status = code
	c.ResponseWriter.WriteHeader(code)
}

func (c *captureResponseWriter) Write(b []byte) (int, error) {
	if !c.wrote {
		c.WriteHeader(http.StatusOK)
	}
	c.buf.Write(b)
	return c.ResponseWriter.Write(b)
}

// buildIdempotencyScope composes the dedupe scope from the client key,
// request path (including device/path parameters) and method. The body is
// intentionally excluded: retries of the same logical operation may carry
// identical bodies, and the contract defines dedupe by key + target, not
// by payload hash. A key reused against another path/device gets a
// distinct scope and therefore a real execution.
func buildIdempotencyScope(r *http.Request, key string) idempotencyScope {
	return idempotencyScope{key: key, path: r.URL.Path, method: r.Method}
}

// replay writes a stored response using the same status, headers and body
// as the original call so retries receive an byte-equivalent replay.
func replay(w http.ResponseWriter, cached storedResponse) {
	for k, vs := range cached.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(cached.Status)
	_, _ = io.Copy(w, bytes.NewReader(cached.Body))
}

// idempotencyMiddleware guarantees exactly-once dispatch per composite
// scope for write requests carrying X-Idempotency-Key:
//
//   - First request: claims the scope, runs the handler once. On a
//     cacheable outcome (< 500) the response is stored and replayed to
//     every retry until the TTL expires; on a 5xx the scope is released so
//     the client can retry with the same key and trigger a real re-dispatch.
//   - Concurrent same-scope request while the first is executing: blocks
//     until the first finishes, then returns the same response (or, on
//     leader failure, runs the handler itself rather than replaying an
//     error).
//   - Different key, path, device or method: independent scope, no cross-talk.
//
// GET/HEAD and keyless requests flow through unchanged.
func idempotencyMiddleware(store *MemoryStore) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if store == nil || !isWriteMethod(r.Method) {
				next.ServeHTTP(w, r)
				return
			}
			key := r.Header.Get(idempotencyHeader)
			if key == "" {
				next.ServeHTTP(w, r)
				return
			}
			scope := buildIdempotencyScope(r, key)

			for attempts := 0; attempts < 2; attempts++ {
				entry, started := store.begin(scope)
				if started {
					runIdempotentLeader(store, scope, next, w, r)
					return
				}
				// Attached to an existing record — wait for its outcome.
				if cached, ok := store.wait(r.Context(), entry); ok {
					replay(w, cached)
					return
				}
				// Either the leader failed and released the scope, or our
				// wait was interrupted. Loop to claim the scope ourselves;
				// on a canceled context begin would run the handler once
				// with a dead context, which fails fast — acceptable and
				// still exactly-once per scope.
			}
			// Defensive fallback (should be unreachable): never silently succeed.
			sendError(w, r, http.StatusServiceUnavailable, ErrCodeServiceUnavailable,
				"idempotent request could not be completed, please retry")
		})
	}
}

// runIdempotentLeader executes the handler exactly once for a claimed
// scope, then either stores the replayable response or releases the scope
// on failure.
func runIdempotentLeader(store *MemoryStore, scope idempotencyScope,
	next http.Handler, w http.ResponseWriter, r *http.Request,
) {
	capture := &captureResponseWriter{ResponseWriter: w, status: http.StatusOK}
	next.ServeHTTP(capture, r)

	// Only cache successful + client-error responses; server errors must be
	// retryable under the same key rather than pinned forever.
	if capture.status < http.StatusInternalServerError {
		store.complete(scope, storedResponse{
			Status:    capture.status,
			Header:    cloneHeader(w.Header()),
			Body:      capture.buf.Bytes(),
			ExpiresAt: time.Now().Add(store.ttl),
		})
		return
	}
	store.fail(scope)
}

// cloneHeader returns a deep copy of an http.Header for safe long-term storage.
func cloneHeader(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for k, vs := range h {
		cp := make([]string, len(vs))
		copy(cp, vs)
		out[k] = cp
	}
	return out
}
