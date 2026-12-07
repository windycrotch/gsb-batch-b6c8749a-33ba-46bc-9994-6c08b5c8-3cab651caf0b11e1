# Blog cache-consistency verification

Reproducible HTTP-level verification for the fix that converges the author-side
write operations with the reader-side cache of `blog_service`.

## The defect being fixed

The reader endpoints `/id/:id` and `/slug/:slug` (exposed externally through
Kong as `/blog/id/:id` and `/blog/slug/:slug`; the Kong route strips the
`/blog` prefix before forwarding) were cache-aside with **two independent fixed
keys** (`blog_<id>` and `blog_<slug>`, TTL 10 min), and **no write path ever
invalidated them**:

- create / update / submit / withdraw / deactivate (author) and publish /
  unpublish (editor) only wrote MongoDB;
- after a title update both keys kept serving the old JSON for up to 10 min;
- after a slug change the old slug key (and the id key containing the old
  slug) kept serving the old article; a slug that cycled back to a previously
  used value could hit a stale key;
- deactivation (`status=false`) / unpublish left a fully readable stale cache
  entry, so readers could still read offline / unpublished articles;
- the id and slug keys could present different versions of the same blog;
- Redis being unavailable at service startup made `store.Connect()` panic and
  kill the process; cache errors in the read handlers already fell back to DB
  for requests, but startup was not resilient.

Author list endpoints (`/author/drafts|submitted|published`) read MongoDB
directly with no cache; the verification proves they reflect the latest
operation immediately.

## The fix

All changes are inside `blog_service` (plus this verification directory). No
route path, response envelope, or authentication/authorization requirement was
changed.

1. **Monotonic document revision** — `model.Blog.Revision` (`bson:"revision"`),
   initialized to `1` on create and atomically `$inc`-remented by every write
   (update, submit, withdraw, deactivate, editor publish/unpublish).
2. **Version-fenced cache protocol** (`api/blog/cache.go`):
   - immutable per-revision payloads: `blog:data:<id>:<rev>`;
   - path pointers: `blog:id:<id>` and `blog:slug:<slug>` holding
     `L<id>:<rev>` (live/public) or `T<id>:<rev>` (tombstone);
   - pointers advance through an atomic Lua **max-revision** script, so a
     concurrent reader that filled a cache entry from an older DB snapshot can
     never regress a pointer already advanced by a later write;
   - `SyncBlogCacheAfterWrite(id, oldSlug)` is called after every successful
     write: it re-reads the committed document, writes the new payload when
     public, advances the id + current-slug pointers to the committed revision,
     tombstones the **previous slug** on rename, and deletes the legacy
     `blog_<id>` / `blog_<slug>` keys. Retried 3×; failures are logged and
     bounded by the 60 s pointer TTL (payload TTL 10 min) — never a permanent
     dirty cache;
   - read paths (`GetCachedBlogById/BySlug`) are cache-first with transparent
     DB fallback and repopulation on every cache miss / tombstone / Redis
     error;
   - a reconnect watcher (`StartCacheReconnectReconciler`) pings Redis every
     second and `FLUSHDB`s the blog cache DB on a down→up transition, so an
     outage that lost invalidations converges immediately on recovery;
   - blog startup no longer panics if Redis is unreachable (warning + DB
     fallback until recovery).
3. **Coherent draft/submitted state** — submit now sets `drafted=false`,
   withdraw sets `drafted=true`, so the author lists match the operation just
   performed (the routes and auth are untouched).

The two reader paths now always reference the same committed revision; after
any successful write the writer has already reconciled the cache before the
HTTP success response is returned.

## Running the verification

Requirements: Git Bash on Windows (or any bash with `docker` CLI + Compose v2,
`go` 1.25+, `openssl`, `curl`). All required Docker images are used from the
local Docker image cache / the configured mirror; Go modules use
`GOPROXY=https://goproxy.cn,direct` if the default proxy is unreachable.

```bash
bash verification/run.sh
```

The script is idempotent: it resets the verification Compose project
(`cacheverify`) with `down -v`, regenerates the git-ignored RSA keys and
`.env` files, builds the two services and the harness, runs every suite, then
performs the boot-restart phase and tears everything down.

Artifacts:

- `verification/runtime/e2e-report.log` — normal + concurrency + failure suites
- `verification/runtime/bootdown-report.log` — blog restarted with Redis down
- `verification/runtime/logs/auth.log`, `blog.log` — service logs
- `verification/runtime/state.json` — token / blog references for the boot phase
- `verification/docker-compose.verify.yml` — isolated infra on host ports
  `27019` (mongo), `5433` (postgres), `6381` (redis-auth), `6382`
  (redis-blog, DB 2), `4223/4224` (NATS)

Useful environment knobs: `KEEP_STACK=1` (leave infra up for inspection),
`SKIP_BOOTDOWN=1`.

The harness is a stdlib-only Go program (`verification/e2e`, own module):

```bash
cd verification/e2e
go run . -auth-base http://127.0.0.1:8010 -blog-base http://127.0.0.1:8011 \
  -state-file ../runtime/state.json -blog-log ../runtime/logs/blog.log
# or a single suite: -suite normal | concurrency | failure
# boot-restart assertions (run.sh orchestrates the restart):
go run . -bootdown -state-file ../runtime/state.json
```

A pure unit test for the fence token parser lives in
`blog_service/api/blog/cache_test.go` (`go test ./api/blog/`).

## What is proved

| Situation | Scenario | Invariant asserted over real HTTP |
|---|---|---|
| Normal | create → update → submit → author lists → editor publish → dual reads → rename+retitle → deactivate | Every write is followed by id and slug reads returning the exact committed version; old slug 404 after rename/deactivate; id/slug payloads deep-equal; author draft/submitted/published lists match state; Redis pointer/tombstone/legacy-key state inspected white-box |
| Concurrency | C1: 4 s rapid submit/withdraw × writer vs 6 reader workers + list poller on an unpublished blog | All ~hundreds of reader requests are clean 404 (never a leaked draft); all writes 200; final lists/state converge |
| Concurrency | C2: four rename cycles (including renaming back to a previously tombstoned slug), 8-worker race hammer per cycle + 30-request barrier burst after each write | No stream observation with wrong slug/impossible version/5xx; every post-write burst sees the new version on both paths; reused old slug serves the newest revision |
| Concurrency | C3: 4 s submit/withdraw burst on a published blog vs 8 reader workers | Every reader response stays on the same consistent published version |
| Cache anomaly | stop `verify-redis-blog`; read + rename/write while down; burst reads; start Redis; wait for reconnect FLUSH marker | Reads during outage fall back to Mongo and return correct v1 then committed v2/new-slug with old slug 404; writes succeed; after recovery the reconciler flushes and reads rebuild correct state; pointers return to `L<id>:4` |
| Restart + Redis down | run.sh stops Redis, kills and restarts the blog process, runs `-bootdown` | A fresh blog process with unreachable Redis serves correct DB content on id and new-slug and 404 on the old slug |

The external Kong entry (`/blog/id/:id`, `/blog/slug/:slug`) is the same gin
routes exercised directly on the blog process (`/id/:id`, `/slug/:slug`);
Kong only adds the `/blog` prefix strip and an API-key edge plugin, neither of
which touches the cache logic. The harness additionally exercises the real
auth chain end-to-end: signup against `auth_service` over HTTP, AUTHOR+EDITOR
roles provisioned in PostgreSQL, and every author/editor request authenticated
by the blog service through NATS RPC to the auth service.
