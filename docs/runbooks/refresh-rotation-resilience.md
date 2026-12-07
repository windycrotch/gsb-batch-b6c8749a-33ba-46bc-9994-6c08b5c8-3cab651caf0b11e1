# Refresh-rotation resilience — local reproduction

How to reproduce, entirely on one machine, the three interacting
refresh-rotation behaviours that hardening work (race grace, transient
IdP release, family-marker TTL) is accepted against. No Docker, no
network, no Keycloak: the fake IdP and the Redis replay store (miniredis)
both run in-process.

## What the sample exercises

Every assertion lives in `handlers/refresh_race_acceptance_test.go` and
runs against **both** replay backends (`memory` and `redis` subtests):

| Test | Goal | What it proves |
|---|---|---|
| `TestAcceptance_RaceGrace_RacingIsBenign_BothStores` | Race | A second submit inside the grace window is `429 refresh_concurrent_submit` + `Retry-After`, family **not** revoked; the winner's rotated token still rotates |
| `TestAcceptance_RaceGrace_RetryAfterStaysInsideGrace_BothStores` | Race | A client that honours the `Retry-After` and still holds the old token retries **inside** the window → still a benign 429, family alive (not read as reuse) |
| `TestAcceptance_RaceGrace_ConcurrentSubmits_BothStores` | Race | N truly-concurrent submits → exactly one winner, the rest `429`, family alive |
| `TestAcceptance_RaceGrace_PastGrace_ReuseRevokesFamily_BothStores` | Replay | A collision past the grace window is `400 refresh_reuse_detected`, the family marker **is** persisted, and a sibling is then refused with `refresh_family_revoked` |
| `TestAcceptance_TransientIdPRelease_BothStores` | IdP flicker | IdP 5xx / 429 / timeout and the local outbound throttle all **release** the single-use claim, so the **same** refresh token retries successfully once the IdP recovers |
| `TestAcceptance_ReleaseFailure_NotRetryable_BothStores` | IdP flicker | If releasing the claim fails, the answer is `400 invalid_grant` **without** `Retry-After` — the client is not told to retry |
| `TestAcceptance_FamilyMarkerTTL_CoversMaxDescendant_BothStores` | Marker TTL | The persisted family marker lives at least `config.MaxRefreshTokenTTL` (90d), covering every descendant's longest possible lifetime |
| `TestSample_ThreeRiskCombo` | All three | Two tabs + a flapping IdP + a stale replay composed on one lineage: benign race, transient release, then reuse-revocation all hold together |

## Run it

```bash
# Just the sample + acceptance group:
go test ./handlers -run 'TestAcceptance_|TestSample_' -v

# Under the race detector too (concurrency paths):
go test ./handlers -race -run 'TestAcceptance_RaceGrace_|TestSample_' -v
```

A single test:

```bash
go test ./handlers -run 'TestAcceptance_TransientIdPRelease_BothStores' -v
```

## Why miniredis, not a real Redis

`TestRedisStore_*` and the `redis` subtests here use
`github.com/alicebob/miniredis/v2`, an in-process Redis reimplementation.
It executes the **same Lua `EVAL`** the production `ClaimOrCheckFamily`
path runs (the atomic claim + grace-compare + on-reuse marker write),
so the accept/collide/grace/revoke branches are the shipped code, not a
mock. `TEST_WITH_REDIS` is not required; nothing binds a port.

## What is *not* covered here

- Cross-replica clock skew between the replicas comparing claim timestamps
  (the Lua branch compares the Go-supplied `NOW`; a future-stamped claim
  from a skewed peer reads as racing). Covered conceptually in
  `docs/redis-production.md` (run replicas under NTP, and rely on the
  90-day family marker for the safety net).
- The IdP's own refresh-token-rotation race when a proxy timeout lands
  *after* the IdP processed the grant — documented in
  `docs/runbooks/idp-outage.md`; the proxy releases its claim correctly,
  and the residual risk is at the IdP.
