package main

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// cachedDeviceData holds the actual cached data and timestamp for
// expiration tracking.
type cachedDeviceData struct {
	data      map[string]interface{} // The cached device data as key-value pairs
	timestamp time.Time              // Time when this data was cached for expiration calculation
}

// cacheGen is one immutable generation (snapshot) of the device cache.
//
// Entries are never mutated in place: a write to the cache produces a
// new generation (copy-on-write) and atomically swaps c.current. A
// request that pins a generation through cachePinMiddleware keeps
// reading the same snapshot for its whole lifetime, even if an
// admin POST /cache/clear or a write handler clears entries in the
// meantime. That is what prevents an in-flight write from observing
// half-new/half-old data after a cache flush.
type cacheGen struct {
	epoch     uint64
	data      map[string]cachedDeviceData
	createdAt time.Time
}

// cachePinKeyType is the unexported context key carrying a request's
// pinned cache view.
type cachePinKeyType struct{}

var cachePinKey = cachePinKeyType{}

// cacheView is the per-request, immutable view of the cache. Reads are
// served from the pinned snapshot; entries fetched mid-request because
// they were absent from the snapshot are stashed in fetched so all
// reads inside the same request still agree with each other.
type cacheView struct {
	gen     *cacheGen
	fetched map[string]map[string]interface{}
}

// deviceCache provides a thread-safe, generation-based caching layer for
// device data with per-entry expiration and snapshot reads.
type deviceCache struct {
	mu      sync.RWMutex
	current *cacheGen   // newest published generation; never nil after init
	history []*cacheGen // retained older generations referenced by in-flight pins
	timeout time.Duration
}

// newDeviceCache returns an initialized cache with an empty first generation.
func newDeviceCache(timeout time.Duration) *deviceCache {
	return &deviceCache{
		current: &cacheGen{epoch: 0, data: map[string]cachedDeviceData{}, createdAt: time.Now()},
		timeout: timeout,
	}
}

// withPinnedView returns a context carrying a pinned view of the current
// cache generation. cachePinMiddleware calls this once per request.
func (c *deviceCache) withPinnedView(ctx context.Context) context.Context {
	c.mu.RLock()
	view := &cacheView{gen: c.current, fetched: map[string]map[string]interface{}{}}
	c.mu.RUnlock()
	return context.WithValue(ctx, cachePinKey, view)
}

// pinnedView extracts the request's pinned view, or nil when the request
// did not pass through cachePinMiddleware (background workers, unit tests).
func (c *deviceCache) pinnedView(ctx context.Context) *cacheView {
	if v, ok := ctx.Value(cachePinKey).(*cacheView); ok {
		return v
	}
	return nil
}

// entryFresh reports whether a cached entry is still within its TTL.
func entryFresh(cached cachedDeviceData, now time.Time, timeout time.Duration) bool {
	return now.Sub(cached.timestamp) < timeout
}

// readGen returns a deep copy of an entry from a single snapshot.
func readGen(gen *cacheGen, deviceID string, now time.Time, timeout time.Duration) (map[string]interface{}, bool) {
	cached, exists := gen.data[deviceID]
	if !exists || !entryFresh(cached, now, timeout) {
		return nil, false
	}
	return deepCopyMap(cached.data), true
}

// get retrieves cached data for a device if it exists and hasn't expired.
//
// When ctx carries a pinned view (the normal HTTP path), reads are
// served from that request's immutable snapshot so a concurrent
// clearAll()/clear() can never interleave between multiple reads of the
// same request. Without a pin (background code, direct unit-test calls)
// the newest generation is used, matching the previous behavior.
//
// Returned maps are deep copies; callers cannot mutate cache contents.
func (c *deviceCache) get(ctx context.Context, deviceID string) (map[string]interface{}, bool) {
	now := time.Now()
	if view := c.pinnedView(ctx); view != nil {
		if data, ok := readGen(view.gen, deviceID, now, c.timeout); ok {
			return data, true
		}
		// Same-request consistency: an entry fetched after the snapshot
		// was taken is reused for the rest of this request rather than
		// re-fetching on every read.
		if data, ok := view.fetched[deviceID]; ok {
			return deepCopyMap(data), true
		}
		return nil, false
	}
	c.mu.RLock()
	gen := c.current
	c.mu.RUnlock()
	return readGen(gen, deviceID, now, c.timeout)
}

// rememberFetch stores data fetched after a request's snapshot was taken
// so subsequent reads within that request see the same value. Outside a
// pinned request it is a no-op (fetchDeviceData persists it via set()).
func (c *deviceCache) rememberFetch(ctx context.Context, deviceID string, data map[string]interface{}) {
	view := c.pinnedView(ctx)
	if view == nil {
		return
	}
	view.fetched[deviceID] = deepCopyMap(data)
}

// set publishes device data into a new cache generation (copy-on-write),
// leaving every previously pinned snapshot untouched.
func (c *deviceCache) set(deviceID string, data map[string]interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prev := c.current
	nextData := make(map[string]cachedDeviceData, len(prev.data)+1)
	for k, v := range prev.data {
		nextData[k] = v
	}
	nextData[deviceID] = cachedDeviceData{data: data, timestamp: time.Now()}
	c.current = &cacheGen{epoch: prev.epoch + 1, data: nextData, createdAt: time.Now()}
}

// clear publishes a new generation without the given device entry.
// Existing pins keep observing the pre-clear snapshot.
func (c *deviceCache) clear(deviceID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prev := c.current
	if _, exists := prev.data[deviceID]; !exists {
		return // nothing to remove; avoid churning the epoch
	}
	nextData := make(map[string]cachedDeviceData, len(prev.data))
	for k, v := range prev.data {
		if k != deviceID {
			nextData[k] = v
		}
	}
	c.publishLocked(&cacheGen{epoch: prev.epoch + 1, data: nextData, createdAt: time.Now()})
}

// clearAll publishes a brand-new empty generation. All in-flight requests
// retain their pinned snapshots and finish on consistent data; only
// requests starting after the flush observe the empty cache.
func (c *deviceCache) clearAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.publishLocked(&cacheGen{epoch: c.current.epoch + 1, data: map[string]cachedDeviceData{}, createdAt: time.Now()})
}

// publishLocked archives the previous generation, retaining it until
// eviction, and installs next as the current generation.
func (c *deviceCache) publishLocked(next *cacheGen) {
	c.history = append(c.history, c.current)
	c.current = next
}

// evictExpired drops stale entries from the current generation and prunes
// history generations that no request can plausibly still pin. Called
// periodically from a background goroutine.
func (c *deviceCache) evictExpired() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()

	cur := c.current
	nextData := make(map[string]cachedDeviceData, len(cur.data))
	for k, v := range cur.data {
		if entryFresh(v, now, c.timeout) {
			nextData[k] = v
		}
	}
	// Publish only when something actually expired to avoid epoch churn.
	if len(nextData) != len(cur.data) {
		c.publishLocked(&cacheGen{epoch: cur.epoch + 1, data: nextData, createdAt: now})
	}

	// Retire history generations older than twice the entry TTL. A pinned
	// request cannot outlive the HTTP server's request timeout, which is
	// bounded well under 2*timeout; the newest generation is always kept.
	cutoff := now.Add(-2 * c.timeout)
	kept := c.history[:0]
	for _, gen := range c.history {
		if gen.createdAt.After(cutoff) {
			kept = append(kept, gen)
		}
	}
	c.history = kept
}

// currentEpoch exposes the generation counter for tests/metrics.
func (c *deviceCache) currentEpoch() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.current.epoch
}

// deepCopyMap creates a recursive deep copy of a map[string]interface{}
func deepCopyMap(src map[string]interface{}) map[string]interface{} {
	dst := make(map[string]interface{}, len(src))
	for k, v := range src {
		dst[k] = deepCopyValue(v)
	}
	return dst
}

// deepCopyValue recursively copies a value
func deepCopyValue(v interface{}) interface{} {
	switch val := v.(type) {
	case map[string]interface{}:
		return deepCopyMap(val)
	case []interface{}:
		dst := make([]interface{}, len(val))
		for i, item := range val {
			dst[i] = deepCopyValue(item)
		}
		return dst
	default:
		return v // primitives (string, bool, float64, nil) are immutable
	}
}

// cachePinMiddleware pins every request to one immutable cache snapshot.
// The pin is what guarantees that POST /cache/clear cannot make an
// in-flight write read a mixture of pre-clear and post-clear entries.
func cachePinMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(deviceCacheInstance.withPinnedView(r.Context())))
	})
}
