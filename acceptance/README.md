# Matchmaking reliability — acceptance & verification

This directory contains the repeatable acceptance harness for the
matchmaking uniqueness/recovery work. The production changes live in
`matchmake/`, `repository/`, `gql/`, `pubsub/` and
`db/migrations/4_matchmaking_reliability.*`.

## What was fixed

| Requirement | Implementation |
| --- | --- |
| One active request per player; duplicate submit returns the existing one | `matchmake_requests` has `UNIQUE(user_id)`; `Repository.CreateMatchmakingRequest` uses `INSERT ... ON CONFLICT (user_id) DO NOTHING` and re-reads the existing row (`created=false`). The GraphQL `createMatchmakingRequest` accepts an optional `rank`. |
| Cancel removes the player from future scans | New `cancelMatchmakingRequest` GraphQL mutation → `Repository.CancelMatchmakingRequestForUser` deletes the row; scans only read surviving rows. Cancellation is idempotent at the repository level. |
| One request per pair per scan; closest rank opponent first | `matchmake.planPairs` builds a disjoint greedy matching: for each request in id order it picks the still-unused compatible opponent with the smallest `|rank diff|` (ties → earlier id) and removes both. Boundary is **inclusive** (`diff <= deltaA && diff <= deltaB`). |
| Atomic create-game + delete requests + notifications | `DbPool.match` runs one `Repository.WithTx` transaction: `SELECT ... FOR UPDATE` on both request rows (ordered ids), re-validate bounds, insert game + `game_user` edges, delete both requests (affected-row check), insert `matchmaking_pairings` ledger and two `matchmake_notifications` outbox rows. Any error rolls the whole pair back. `WithTx` now always rolls back on failure and every repository write uses the enclosing tx. |
| Concurrent scans cannot double-pair | Row locks + existence check inside the tx (`ErrMatchmakingRequestMissing` → pair skipped as a no-op). An in-process scan mutex serializes ticks; cross-process safety comes from the locks and the unique constraint. Notification dispatch claims outbox rows with `FOR UPDATE SKIP LOCKED` in its own tx. |
| Notification push failure must not break the match or cause re-pair | Notifications are written to the outbox in the commit tx and delivered **after commit** via PG `NOTIFY`. A failed delivery leaves the row `pending` (attempt counter) and a later scan retries it; the committed game stays queryable (`game`/`games` GraphQL and repository reads) and the deleted requests prevent re-pairing. Healthy delivery yields exactly one event per player. |
| Recoverable after mid-transaction failure / retry | Rollback leaves no game/ledger/outbox and keeps both requests; the next scan replans and commits exactly once. The pairing ledger records game↔users↔requests for audit/recovery. |

## Running the checks

### 1. Fast pure unit tests (no database)

```bash
go test ./matchmake/ ./game/
```

`matchmake/planner_test.go` covers closest-opponent selection, inclusive
boundaries and disjointness. The pre-existing `Test_tick` keeps passing.

### 2. Database-backed acceptance tests (real Postgres)

`matchmake/acceptance_db_test.go` spins up a dedicated `tengen_acceptance`
database, applies all migrations, starts a real PG LISTEN/NOTIFY subscriber
and exercises A1–A8 including fault injection (a trigger that fails the
DELETE step), a failing notifier with outbox recovery, and 8 concurrent
scanners plus 32 concurrent duplicate submits.

Start Postgres (the pinned old `lib/pq v1.0.0` needs md5/SCRAM-free auth;
the local eval uses `postgres:11`):

```bash
docker run -d --name tengen-eval-pg11 \
  -e POSTGRES_USER=tengen -e POSTGRES_PASSWORD=tengen \
  -e POSTGRES_DB=tengen -p 54398:5432 postgres:11
```

Then:

```bash
TENGEN_DB_HOST=127.0.0.1 TENGEN_DB_PORT=54398 \
TENGEN_DB_USER=tengen TENGEN_DB_PASSWORD=tengen \
  go test ./matchmake/ -run TestAcceptance -v -count=1
```

Without `TENGEN_DB_PORT` these tests skip and the package's pure tests run.
The repository and gql suites use the same `TENGEN_DB_*` variables (their
`test.TestMain` creates `tengen_test_repository` / `tengen_test_gql`).

### 3. Full black-box end-to-end (real binaries + HTTP + WebSocket)

`acceptance/run_e2e.sh` builds `tengen`, creates a fresh `tengen_e2e`
database with migrations, boots `tengen server`, registers 16 users over
HTTP, drives the GraphQL mutations (including duplicate submit and cancel),
opens the legacy `graphql-ws` subscription for each paired player, runs
`tengen matchmake` in `TENGEN_MATCHMAKE_ONCE=1` rounds (including a
concurrent-submission round), and asserts 74 checks: DB invariants
(empty queue, 7 games × 2 player edges, 14 sent outbox rows, every user in
exactly one game) and exactly-one WS notification per paired player with the
correct game id.

```bash
TENGEN_DB_HOST=127.0.0.1 TENGEN_DB_PORT=54398 \
TENGEN_DB_USER=tengen TENGEN_DB_PASSWORD=tengen \
  bash acceptance/run_e2e.sh
```

The driver itself is `acceptance/e2e/main.go`; the server log is written to
`acceptance/bin/server.log`.

## Scenario → check mapping

| Scenario | Where verified |
| --- | --- |
| Normal pairing | `TestAcceptance_A2_*`, e2e round 1 (A-B) |
| Rank boundary (inclusive / out of range) | `TestPlanPairs_InclusiveRankBoundary`, `TestAcceptance_RankBoundary`, e2e C-D (diff == delta) and E-F (diff > stricter delta) |
| Duplicate submission | `TestAcceptance_A1_*`, `TestAcceptance_ConcurrentDuplicateSubmits`, e2e G duplicate over HTTP |
| Cancel then scan | `TestAcceptance_CancelExcludesFromScan`, e2e H cancel → round 1 unpaired → re-submit → round 2 paired |
| Mid-transaction failure + retry | `TestAcceptance_MidTransactionFailureRollsBackAndRetries` (DELETE-failure trigger) |
| Notification failure after commit + recovery | `TestAcceptance_NotificationFailureRecoversWithoutRepair` (failing notifier → outbox retry) |
| Concurrency between scans/submits | `TestAcceptance_ConcurrentScansAndSubmits` (8 scanners × 3 rounds + 20 concurrent submits), e2e round 3 (6 concurrent HTTP submits) |
| Exactly-once notifications | Live PG subscriber counts in every DB test; GraphQL WebSocket events in the e2e driver |
| Final queue / association completeness | SQL assertions in both suites and the e2e final invariants |
