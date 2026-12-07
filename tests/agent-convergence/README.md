# Agent convergence acceptance harness

This directory contains the local, reproducible acceptance scenario for the
`/quota/sync`, `/users/sync`, `/quota/reset`, `/runtime/user/add` and
`/runtime/user/remove` convergence work.

## What it verifies

The agent now has a single serialized `Coordinator`
(`cmd/ovpn-agent/convergence.go`) that projects the authoritative database state onto
Xray with the precedence **quota-ban > expiry/disabled > runtime-add**. All five HTTP
entry points and the collector's periodic enforcement run through it.

The harness covers, against the real `ovpn-agent` binary and a mock Xray gRPC server:

- three user classes — quota-banned (`banned@accept.test`, usage exactly at the cap),
  expired (`expired@accept.test`), normal (`normal@accept.test`) — plus a
  quota+expiry precedence user (`both@accept.test`);
- every path (sync, reset, add, remove) and the three-way invariant between HTTP
  response codes, the mock Xray user set, and the agent SQLite/API state;
- idempotent duplicate add/remove;
- a 120-request concurrent conflicting burst followed by stable reconciled reads;
- POSIX SIGTERM draining of an in-flight slow Xray write (the deterministic,
  cross-platform drain/race coverage lives in the Go tests below).

## Run

```bash
bash tests/agent-convergence/run_acceptance.sh
```

This runs the Go test suites first (`go test ./cmd/ovpn-agent/ ./internal/stats/`),
builds `ovpn-agent` and `mockxray`, then runs `acceptance_driver.py`.

If the default Go proxy is unreachable in the workstation environment but
`https://goproxy.cn` works and a warm module cache exists (e.g.
`C:/Users/admin/go/pkg/mod`), invoke with:

```bash
GOMODCACHE="C:/Users/admin/go/pkg/mod" GOPROXY="https://goproxy.cn,direct" \
  bash tests/agent-convergence/run_acceptance.sh
```

On Windows the driver's POSIX SIGTERM-drain section is skipped (native Windows
processes cannot receive a catchable SIGTERM from Python); the equivalent
blocking-write drain contract is asserted deterministically by
`TestCoordinatorShutdownDrainsInFlightWrite` /
`TestCoordinatorShutdownInFlightFailureIsReported` (also run under `-race`).

To run only the fast deterministic Go checks (including `-race`):

```bash
go test ./cmd/ovpn-agent/ -count=1 -run 'TestConvergence|TestPlanTagDecision|TestCoordinator'
go test -race -gcflags='github.com/xtls/xray-core/proxy/vless/...=-d=checkptr=0' \
  ./cmd/ovpn-agent/ -count=1
```

## Pieces

- `mockxray/main.go` — minimal Xray Handler + Stats gRPC server with an in-memory
  per-inbound member set and a HTTP control API (`/state`, `/control/add-delay`,
  `/health`). It emulates Xray's `already exists` / `user not found` errors.
- `acceptance_driver.py` — stdlib-only orchestrator and assertions; starts both
  processes on free loopback ports, seeds rolling-window traffic directly into the
  agent SQLite database, drives the scenario, and tears processes down.
- `sample/*.json` — the synced policy payloads for the four sample users.

The Go-side acceptance tests in `cmd/ovpn-agent/convergence_test.go` use a
stateful in-process Xray double and additionally cover post-commit failure + retry
convergence, the race detector, and the exact shutdown-drain contract with a blocking
runtime write.
