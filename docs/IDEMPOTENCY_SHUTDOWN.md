# Idempotency and Graceful Shutdown

This document describes the exactly-once write guarantees and the SIGTERM
drain behavior implemented in `idempotency.go`, `cache.go`, `shutdown.go`
and the middleware wiring in `server.go`.

## 1. Idempotency scope and lifecycle

Clients send `X-Idempotency-Key` on write requests (POST/PUT/PATCH/DELETE).
The dedupe scope is the composite of:

| Component | Source | Purpose |
|-----------|--------|---------|
| key | `X-Idempotency-Key` header | client-generated operation ID |
| path | `r.URL.Path` | device + endpoint (e.g. `/reboot/192.168.1.10`) |
| method | `r.Method` | verb |

Two requests share a record only when **all three** match. Reusing the same
key against another device/path or verb therefore executes independently —
no cross-talk. GET/HEAD and keyless requests bypass the middleware.

Each scope has two states:

- **executing** — the first caller is running the handler. Concurrent
  same-scope requests block on the entry's `done` channel and return the
  *same* response when it finishes; the downstream write is dispatched
  exactly once.
- **completed** — the response (status, headers, body) is stored and
  replayed byte-for-byte until `IdempotencyTTL` (7 days) expires.

Failure policy:

- Outcomes with status `< 500` (success and 4xx client errors) are cached
  and replayed.
- A `5xx` outcome calls `fail()`, which **deletes the record** and unblocks
  waiters. The next same-key request re-runs the handler and genuinely
  re-dispatches — a failed attempt never permanently occupies the key.
- Expired records are evicted lazily on access and periodically by the
  background evictor; an in-flight record is never evicted. After expiry,
  the same key is treated as a brand-new request.

## 2. Device cache snapshots during flushes

`deviceCache` is generation-based (copy-on-write). `cachePinMiddleware`
pins every request to one immutable cache generation:

- `POST /cache/clear` (single device or whole cache) publishes a new
  generation; it never mutates the snapshot an in-flight request is
  reading, so a write cannot observe half-new/half-old data.
- Data fetched mid-request because it was absent from the pinned snapshot
  is stored in the per-request view and reused by later reads in the same
  request.
- Old generations are reclaimed by `evictExpired` after twice the cache TTL.

## 3. SIGTERM drain

`shutdownManager` (configured via `SHUTDOWN_GRACE_PERIOD_SECONDS`, default
25s) drives the four shutdown phases in `runServer`:

1. `BeginShutdown()` flips drain mode. `shutdownMiddleware` rejects every
   **new** write with HTTP **503** using the existing error envelope
   (`error_code=SERVICE_UNAVAILABLE`, `request_id`, plus
   `Connection: close`). Reads, `/health`, `/healthz`, `/readyz`,
   `/metrics` and `/version` stay available.
2. `Wait()` blocks until all writes admitted before the signal complete,
   or the grace period elapses. Admitted writes return their real result.
3. `server.Shutdown()` stops the HTTP listener (outer timeout is
   `grace + 5s`, so the write-drain deadline stays owned by step 2).
4. `taskWorkerPool.Stop()` flushes already-queued TR-069 tasks.

If the grace period expires while a write is still running, `Wait()`
returns false and the process exits without fabricating success: the
client's connection is closed by `Shutdown`, and a retry (same
idempotency key) is safe because the write either completed (replay) or
never finished (re-execute).

Set the grace period **below** the orchestrator's SIGKILL deadline, e.g.
k8s `terminationGracePeriodSeconds: 30` with the default 25s drain.

## 4. Middleware order

```
requestID → apiVersion → logger → metrics → audit → recover
  → timeout → cachePin → rateLimit → auth → security → CORS
  → [api group] shutdown → inFlightTracker → idempotency → handler
```

The drain boundary sits in front of idempotency so no new write work —
including replay bookkeeping — starts during drain.

## 5. Local verification

All commands assume the repo root. On an air-gapped machine set
`GOPROXY` to a reachable mirror once; the tests need no GenieACS because
they use `httptest` mocks.

### Automated tests

```bash
# Focused: the three required scenario families
go test -race -run 'TestIdempotency|TestMemoryStore|TestShutdown|TestIntegration|TestDeviceCache' -v .

# Full suite with the race detector
go test -race -count=1 ./...
```

What the key tests prove:

| Test | Guarantee |
|------|-----------|
| `TestIdempotencyMiddlewareConcurrentSameKey` | 12 concurrent same-key calls → exactly 1 dispatch, identical responses |
| `TestIdempotencyMiddlewareRetryAfterFailure` | first call 500, same-key retry re-dispatches and then replays success |
| `TestIdempotencyMiddlewareDifferentScopesNoCrossTalk` | same key, different device path → independent executions |
| `TestMemoryStore_ExpiredEntryTreatedAsNew` | post-TTL reuse is a new request |
| `TestMemoryStore_EvictKeepsInFlight` | cleanup never removes an executing entry |
| `TestDeviceCache_PinnedSnapshotSurvivesClearAll` | in-flight reads stay consistent across a cache flush |
| `TestShutdownMiddleware_NewWriteGets503Envelope` | drain 503 keeps the error envelope + request_id |
| `TestShutdownMiddleware_InFlightWriteCompletes` | accepted write returns its real result after drain starts |
| `TestShutdownMiddleware_GraceExpiryDoesNotFakeSuccess` | expired grace reports failure, never fake success |
| `TestIntegration_*` | same guarantees through the real HTTP stack |

### Manual end-to-end smoke test

```bash
# 1. Run the service (no upstream required for the drain check)
GENIEACS_BASE_URL=http://127.0.0.1:7557 APP_PORT=8080 go run .

# 2. Repeated same-key write against any write endpoint while the service
#    is healthy — the first is accepted, retries replay the first response.
for i in 1 2 3; do
  curl -s -o /dev/null -w '%{http_code}\n' -X POST \
    -H 'X-Idempotency-Key: smoke-001' \
    http://localhost:8080/api/v1/genieacs/reboot/192.168.1.10
done

# 3. SIGTERM: new writes must answer 503 with the error envelope, health stays 200.
kill -TERM <pid>
curl -s -X POST -H 'X-Idempotency-Key: smoke-late' \
  http://localhost:8080/api/v1/genieacs/reboot/192.168.1.10
# -> {"code":503,"status":"Service Unavailable",
#     "error_code":"SERVICE_UNAVAILABLE","data":"service is shutting down; ...",
#     "request_id":"..."}
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8080/health   # -> 200
```

Windows note: self-sent `os.Process.Signal(SIGINT)` is not supported on
Windows, so the lifecycle tests drive shutdown through the
`shutdownNotify` test seam (`withTestShutdownSignal`) rather than process
signals; the production signal handling is unchanged.
