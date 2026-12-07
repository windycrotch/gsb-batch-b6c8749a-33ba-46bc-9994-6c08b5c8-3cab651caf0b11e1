package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildIdempotencyDrainRouter assembles the same middleware ordering used by
// runServer (shutdown -> tracker -> idempotency) around a controllable write
// handler and a public health route, for end-to-end behavior tests without
// standing up the full server or GenieACS.
func buildIdempotencyDrainRouter(t *testing.T, mgr *shutdownManager, store *MemoryStore, write http.HandlerFunc) http.Handler {
	t.Helper()
	r := chi.NewRouter()
	r.Get("/health", healthCheckHandler)
	r.Route("/api/v1/genieacs", func(r chi.Router) {
		r.Use(func(next http.Handler) http.Handler {
			// Minimal request-id bridge so error envelopes carry request_id.
			return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				ctx := WithRequestID(req.Context(), req.Header.Get("X-Request-ID"))
				next.ServeHTTP(w, req.WithContext(ctx))
			})
		})
		r.Use(shutdownMiddleware(mgr))
		r.Use(inFlightTrackerMiddleware(mgr))
		r.Use(idempotencyMiddleware(store))
		r.Post("/reboot/{ip}", write)
		r.Post("/cache/clear", write)
	})
	return r
}

// TestIntegration_ConcurrentSameKeyExactlyOnce drives the full middleware
// stack: concurrent retries of one key produce exactly one handler
// invocation and identical responses for every client.
func TestIntegration_ConcurrentSameKeyExactlyOnce(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	store := NewMemoryStore()
	var dispatches int32
	entered := make(chan struct{})
	release := make(chan struct{})

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&dispatches, 1)
		close(entered)
		<-release
		sendResponse(w, http.StatusAccepted, map[string]string{"message": "rebooted"})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	const clients = 10
	var wg sync.WaitGroup
	codes := make([]int, clients)
	wg.Add(clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost,
				server.URL+"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
			req.Header.Set("X-Idempotency-Key", "e2e-key-1")
			resp, err := server.Client().Do(req)
			if err != nil {
				codes[i] = -1
				return
			}
			defer resp.Body.Close()
			codes[i] = resp.StatusCode
		}(i)
	}

	<-entered
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, code := range codes {
		assert.Equal(t, http.StatusAccepted, code, "client %d", i)
	}
	assert.Equal(t, int32(1), atomic.LoadInt32(&dispatches),
		"exactly one device dispatch for N concurrent same-key requests")
}

// TestIntegration_FailureThenSameKeyRetryRedispatch: a 500 first attempt is
// not cached; retrying the same key after the failure reaches the handler
// again and returns the successful second result.
func TestIntegration_FailureThenSameKeyRetryRedispatch(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	store := NewMemoryStore()
	var attempts int32

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n == 1 {
			sendError(w, r, http.StatusInternalServerError, ErrCodeInternal, "upstream blew up")
			return
		}
		sendResponse(w, http.StatusAccepted, map[string]string{"message": "ok"})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	do := func() (int, Response) {
		req, _ := http.NewRequest(http.MethodPost,
			server.URL+"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", "e2e-flaky")
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		var env Response
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&env))
		return resp.StatusCode, env
	}

	code1, env1 := do()
	require.Equal(t, http.StatusInternalServerError, code1)
	assert.Equal(t, ErrCodeInternal, env1.ErrorCode)

	code2, env2 := do()
	assert.Equal(t, http.StatusAccepted, code2)
	assert.Equal(t, StatusSuccess, env2.Status)
	assert.Equal(t, int32(2), atomic.LoadInt32(&attempts),
		"same key after failure must trigger a real second dispatch")

	// Further retries replay the success.
	code3, _ := do()
	assert.Equal(t, http.StatusAccepted, code3)
	assert.Equal(t, int32(2), atomic.LoadInt32(&attempts))
}

// TestIntegration_DrainReturns503EnvelopeAndCompletesInFlight exercises the
// complete SIGTERM sequence against a real HTTP listener:
//
//  1. a write is accepted and held open,
//  2. BeginShutdown flips drain mode — a new write gets 503 with the
//     standard envelope while /health stays 200,
//  3. the held write finishes with its real 202,
//  4. Wait reports a clean drain.
func TestIntegration_DrainReturns503EnvelopeAndCompletesInFlight(t *testing.T) {
	mgr := newShutdownManager(3 * time.Second)
	store := NewMemoryStore()
	handlerEntered := make(chan struct{})
	releaseHandler := make(chan struct{})

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, _ *http.Request) {
		close(handlerEntered)
		<-releaseHandler
		sendResponse(w, http.StatusAccepted, map[string]string{"message": "done"})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	inFlightResult := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost,
			server.URL+"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", "drain-key")
		resp, err := server.Client().Do(req)
		if err != nil {
			inFlightResult <- -1
			return
		}
		_ = resp.Body.Close()
		inFlightResult <- resp.StatusCode
	}()

	<-handlerEntered
	mgr.BeginShutdown()

	// New write during drain: 503 + envelope.
	newReq, _ := http.NewRequest(http.MethodPost,
		server.URL+"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
	newReq.Header.Set("X-Idempotency-Key", "drain-key-late")
	newReq.Header.Set("X-Request-ID", "rid-drain-e2e")
	resp503, err := server.Client().Do(newReq)
	require.NoError(t, err)
	assert.Equal(t, http.StatusServiceUnavailable, resp503.StatusCode)
	var env Response
	require.NoError(t, json.NewDecoder(resp503.Body).Decode(&env))
	_ = resp503.Body.Close()
	assert.Equal(t, ErrCodeServiceUnavailable, env.ErrorCode)
	assert.Equal(t, "rid-drain-e2e", env.RequestID)

	// Health stays public and healthy.
	healthResp, err := server.Client().Get(server.URL + "/health")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, healthResp.StatusCode)
	_ = healthResp.Body.Close()

	// In-flight write completes with its real result.
	close(releaseHandler)
	select {
	case code := <-inFlightResult:
		assert.Equal(t, http.StatusAccepted, code)
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight write never returned")
	}
	assert.True(t, mgr.Wait())
}

// TestIntegration_DrainGraceExpiryReportsFalse covers the no-fake-success
// rule at the integration boundary: an over-long in-flight write means Wait
// reports false even though the process is being terminated.
func TestIntegration_DrainGraceExpiryReportsFalse(t *testing.T) {
	mgr := newShutdownManager(50 * time.Millisecond)
	store := NewMemoryStore()
	entered := make(chan struct{})
	release := make(chan struct{})

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		sendResponse(w, http.StatusAccepted, map[string]string{"message": "done"})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	go func() {
		req, _ := http.NewRequest(http.MethodPost,
			server.URL+"/api/v1/genieacs/reboot/192.168.1.10", strings.NewReader("{}"))
		resp, err := server.Client().Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	<-entered
	mgr.BeginShutdown()
	assert.False(t, mgr.Wait())
	close(release)
	assert.Eventually(t, func() bool { return mgr.ActiveCount() == 0 },
		2*time.Second, 10*time.Millisecond)
}

// TestIntegration_CacheClearDoesNotTearInFlightWrite proves the generation
// pin through the real HTTP stack: a handler that reads two devices gets
// consistent data even though an admin clearAll lands between the reads.
func TestIntegration_CacheClearDoesNotTearInFlightWrite(t *testing.T) {
	cache := newDeviceCache(time.Minute)
	origCache := deviceCacheInstance
	deviceCacheInstance = cache
	t.Cleanup(func() { deviceCacheInstance = origCache })

	cache.set("device-1", map[string]interface{}{"v": "snapshot"})
	cache.set("device-2", map[string]interface{}{"v": "snapshot"})

	mgr := newShutdownManager(2 * time.Second)
	store := NewMemoryStore()
	readOK := make(chan struct{})

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		d1, ok1 := cache.get(ctx, "device-1")
		// Admin flushes the whole cache mid-request.
		cache.clearAll()
		d2, ok2 := cache.get(ctx, "device-2")
		if ok1 && ok2 && d1["v"] == "snapshot" && d2["v"] == "snapshot" {
			close(readOK)
		}
		sendResponse(w, http.StatusAccepted, map[string]string{"message": "processed"})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	// cachePinMiddleware is normally mounted globally in runServer; mount it
	// here as well to reproduce the production request context.
	pinned := cachePinMiddleware(router)
	server.Config.Handler = pinned

	req, _ := http.NewRequest(http.MethodPost,
		server.URL+"/api/v1/genieacs/cache/clear", strings.NewReader("{}"))
	req.Header.Set("X-Idempotency-Key", "pin-key")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	_ = resp.Body.Close()

	select {
	case <-readOK:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight read observed torn cache state after clearAll")
	}

	// A subsequent request sees the empty cache.
	ctx := cache.withPinnedView(context.Background())
	_, ok := cache.get(ctx, "device-1")
	assert.False(t, ok)
}

// TestIntegration_SameKeyDifferentDeviceNoCrossTalk is the HTTP-level guard
// for the composite scope: the same key against two device IPs dispatches
// twice and each response matches its own path.
func TestIntegration_SameKeyDifferentDeviceNoCrossTalk(t *testing.T) {
	mgr := newShutdownManager(2 * time.Second)
	store := NewMemoryStore()
	var dispatches int32

	router := buildIdempotencyDrainRouter(t, mgr, store, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&dispatches, 1)
		ip := chi.URLParam(r, "ip")
		sendResponse(w, http.StatusAccepted, map[string]string{"device": ip})
	})
	server := httptest.NewServer(router)
	defer server.Close()

	call := func(ip string) Response {
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("%s/api/v1/genieacs/reboot/%s", server.URL, ip), strings.NewReader("{}"))
		req.Header.Set("X-Idempotency-Key", "shared-across-devices")
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		var env Response
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&env))
		return env
	}

	env1 := call("192.168.1.10")
	env2 := call("192.168.1.20")
	// Replay each to confirm scopes stay independent.
	env1b := call("192.168.1.10")

	data1, _ := json.Marshal(env1.Data)
	data1b, _ := json.Marshal(env1b.Data)
	assert.JSONEq(t, string(data1), string(data1b))
	assert.NotEqual(t, string(data1), func() string { b, _ := json.Marshal(env2.Data); return string(b) }())
	assert.Equal(t, int32(2), atomic.LoadInt32(&dispatches))
}
