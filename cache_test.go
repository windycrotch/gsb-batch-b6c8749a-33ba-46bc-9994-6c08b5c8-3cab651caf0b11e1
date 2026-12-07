package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// --- Device Cache Tests ---

func TestDeviceCache(t *testing.T) {
	cache := newDeviceCache(50 * time.Millisecond)
	testData := map[string]interface{}{"key": "value"}
	deviceID := "test-device"
	cache.set(deviceID, testData)
	_, found := cache.get(context.Background(), deviceID)
	assert.True(t, found)
}

func TestDeviceCache_Timeout(t *testing.T) {
	cache := newDeviceCache(10 * time.Millisecond)

	testData := map[string]interface{}{"key": "value"}
	deviceID := "test-device"

	cache.set(deviceID, testData)
	time.Sleep(20 * time.Millisecond)

	_, found := cache.get(context.Background(), deviceID)
	assert.False(t, found)
}

func TestDeviceCache_Clear(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)

	cache.set("device-1", map[string]interface{}{"key": "val1"})
	cache.set("device-2", map[string]interface{}{"key": "val2"})

	cache.clear("device-1")

	_, found1 := cache.get(context.Background(), "device-1")
	assert.False(t, found1, "device-1 should be cleared")

	_, found2 := cache.get(context.Background(), "device-2")
	assert.True(t, found2, "device-2 should still exist")
}

func TestDeviceCache_ClearAll(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)

	cache.set("device-1", map[string]interface{}{"key": "val1"})
	cache.set("device-2", map[string]interface{}{"key": "val2"})

	cache.clearAll()

	_, found1 := cache.get(context.Background(), "device-1")
	_, found2 := cache.get(context.Background(), "device-2")
	assert.False(t, found1, "device-1 should be cleared")
	assert.False(t, found2, "device-2 should be cleared")
}

func TestDeviceCache_DeepCopy(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)

	original := map[string]interface{}{
		"nested": map[string]interface{}{"inner": "original"},
	}
	cache.set("device-1", original)

	// Get a copy and modify it
	copy1, found := cache.get(context.Background(), "device-1")
	assert.True(t, found)

	nested := copy1["nested"].(map[string]interface{})
	nested["inner"] = "modified"

	// Original cache should be unaffected
	copy2, found := cache.get(context.Background(), "device-1")
	assert.True(t, found)
	nested2 := copy2["nested"].(map[string]interface{})
	assert.Equal(t, "original", nested2["inner"], "cached data should not be mutated by caller")
}

func TestDeepCopyValue_Slice(t *testing.T) {
	original := map[string]interface{}{
		"list": []interface{}{"a", "b", map[string]interface{}{"nested": true}},
	}
	copied := deepCopyMap(original)

	// Modify copied slice
	copiedList := copied["list"].([]interface{})
	copiedList[0] = "modified"

	// Original should be unaffected
	originalList := original["list"].([]interface{})
	assert.Equal(t, "a", originalList[0])
}

func TestDeepCopyValue_Primitives(t *testing.T) {
	original := map[string]interface{}{
		"str":   "hello",
		"num":   float64(42),
		"flag":  true,
		"empty": nil,
	}
	copied := deepCopyMap(original)
	assert.Equal(t, original, copied)
}

func TestDeviceCache_Concurrent(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func(id string) {
			defer wg.Done()
			cache.set(id, map[string]interface{}{"key": id})
		}(fmt.Sprintf("device-%d", i))
		go func(id string) {
			defer wg.Done()
			cache.get(context.Background(), id)
		}(fmt.Sprintf("device-%d", i))
	}
	wg.Wait()
}

// TestDeviceCache_PinnedSnapshotSurvivesClearAll proves the core
// half-new/half-old guarantee: a request that pinned a generation before
// an admin cache flush keeps reading consistent pre-flush data for its
// whole lifetime, while a fresh request observes the flushed cache.
func TestDeviceCache_PinnedSnapshotSurvivesClearAll(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)
	cache.set("device-1", map[string]interface{}{"v": "before"})
	cache.set("device-2", map[string]interface{}{"v": "before"})

	// In-flight request pins the current generation.
	pinnedCtx := cache.withPinnedView(context.Background())

	// Admin flushes the whole cache while the request is running.
	cache.clearAll()

	// The pinned request still sees both entries from its own snapshot.
	d1, ok1 := cache.get(pinnedCtx, "device-1")
	d2, ok2 := cache.get(pinnedCtx, "device-2")
	assert.True(t, ok1, "pinned read of device-1 must survive clearAll")
	assert.True(t, ok2, "pinned read of device-2 must survive clearAll")
	assert.Equal(t, "before", d1["v"])
	assert.Equal(t, "before", d2["v"])

	// A brand-new request sees the empty cache.
	_, fresh1 := cache.get(context.Background(), "device-1")
	_, fresh2 := cache.get(context.Background(), "device-2")
	assert.False(t, fresh1)
	assert.False(t, fresh2)
}

// TestDeviceCache_PinnedSnapshotSurvivesSingleClear checks the per-device
// clear path against an in-flight pinned request.
func TestDeviceCache_PinnedSnapshotSurvivesSingleClear(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)
	cache.set("device-1", map[string]interface{}{"v": "before"})
	cache.set("device-2", map[string]interface{}{"v": "keep"})

	pinnedCtx := cache.withPinnedView(context.Background())

	cache.clear("device-1")

	// Pinned request still observes its consistent snapshot.
	_, ok1 := cache.get(pinnedCtx, "device-1")
	_, ok2 := cache.get(pinnedCtx, "device-2")
	assert.True(t, ok1)
	assert.True(t, ok2)

	// New request: device-1 gone, device-2 retained.
	_, fresh1 := cache.get(context.Background(), "device-1")
	assert.False(t, fresh1)
	_, fresh2 := cache.get(context.Background(), "device-2")
	assert.True(t, fresh2)
}

// TestDeviceCache_PinRemembersFetchedData verifies that an entry fetched
// mid-request (after the snapshot was taken) is reused by later reads in
// the same request instead of disappearing on the next read.
func TestDeviceCache_PinRemembersFetchedData(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)
	pinnedCtx := cache.withPinnedView(context.Background())

	// Not in the snapshot the request pinned.
	_, ok := cache.get(pinnedCtx, "late-device")
	assert.False(t, ok)

	cache.rememberFetch(pinnedCtx, "late-device", map[string]interface{}{"v": "fetched"})

	got, ok := cache.get(pinnedCtx, "late-device")
	assert.True(t, ok)
	assert.Equal(t, "fetched", got["v"])
}

// TestDeviceCache_EvictExpiredPrunesHistory ensures old pinned
// generations are eventually reclaimed so memory cannot grow unbounded.
func TestDeviceCache_EvictExpiredPrunesHistory(t *testing.T) {
	cache := newDeviceCache(10 * time.Millisecond)
	cache.set("device-1", map[string]interface{}{"v": "old"})
	epochAtStart := cache.currentEpoch()
	cache.clearAll() // pushes the prior generation into history

	time.Sleep(30 * time.Millisecond)
	cache.evictExpired()

	// History beyond 2*timeout is pruned.
	cache.mu.RLock()
	historyLen := len(cache.history)
	cache.mu.RUnlock()
	assert.Zero(t, historyLen, "expired history generations must be pruned")
	assert.GreaterOrEqual(t, cache.currentEpoch(), epochAtStart)
}

// TestCachePinMiddleware_CarriesPinnedContext verifies the HTTP middleware
// injects a cache view into the request context so handlers transparently
// read their pinned snapshot.
func TestCachePinMiddleware_CarriesPinnedContext(t *testing.T) {
	// cachePinMiddleware pins the package-level cache instance.
	origCache := deviceCacheInstance
	deviceCacheInstance = newDeviceCache(30 * time.Second)
	t.Cleanup(func() { deviceCacheInstance = origCache })
	deviceCacheInstance.set("device-1", map[string]interface{}{"v": "pinned"})

	var sawPinned bool
	h := cachePinMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, sawPinned = deviceCacheInstance.get(r.Context(), "device-1")
	}))

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	assert.True(t, sawPinned, "handler must read through the pinned context")
}

// TestCachePinMiddleware_SnapshotIsStableUnderConcurrentFlush hammers
// clearAll from another goroutine while pinned reads continue: the pinned
// request must always see its original snapshot (race detector guards the
// concurrent map access paths).
func TestCachePinMiddleware_SnapshotIsStableUnderConcurrentFlush(t *testing.T) {
	cache := newDeviceCache(30 * time.Second)
	cache.set("device-1", map[string]interface{}{"v": "stable"})

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				cache.clearAll()
				cache.set("device-1", map[string]interface{}{"v": "stable"})
			}
		}
	}()

	pinnedCtx := cache.withPinnedView(context.Background())
	for i := 0; i < 200; i++ {
		got, ok := cache.get(pinnedCtx, "device-1")
		assert.True(t, ok)
		assert.Equal(t, "stable", got["v"])
	}
	close(stop)
	wg.Wait()
}

// TestDeviceCache_EvictWhenNothingExpiredKeepsEpoch ensures a no-op
// eviction does not churn the generation counter.
func TestDeviceCache_EvictWhenNothingExpiredKeepsEpoch(t *testing.T) {
	cache := newDeviceCache(time.Minute)
	cache.set("device-1", map[string]interface{}{"v": "fresh"})
	epochBefore := cache.currentEpoch()

	cache.evictExpired()

	assert.Equal(t, epochBefore, cache.currentEpoch(), "fresh entries must not trigger a new generation")
	got, ok := cache.get(context.Background(), "device-1")
	assert.True(t, ok)
	assert.Equal(t, "fresh", got["v"])
}
