#!/usr/bin/env bash
# Black-box end-to-end acceptance for the matchmaking reliability fix.
# Starts from a clean Postgres database, builds the tengen binary, boots the
# real GraphQL server and drives HTTP mutations, WebSocket subscriptions and
# one-shot matchmaker scans.
#
# Prerequisites: a reachable Postgres (defaults match the local eval
# container on 127.0.0.1:54398 with user/password/db tengen). Override with
# TENGEN_DB_HOST/PORT/USER/PASSWORD.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

mkdir -p acceptance/bin

# Clean up any server/matchmaker binaries left by a previous interrupted run
# (on Windows a running tengen.exe also locks the build output).
if command -v taskkill >/dev/null 2>&1; then
  taskkill //F //IM tengen.exe >/dev/null 2>&1 || true
fi

export TENGEN_DB_HOST="${TENGEN_DB_HOST:-127.0.0.1}"
export TENGEN_DB_PORT="${TENGEN_DB_PORT:-54398}"
export TENGEN_DB_USER="${TENGEN_DB_USER:-tengen}"
export TENGEN_DB_PASSWORD="${TENGEN_DB_PASSWORD:-tengen}"

E2E_BIN="$REPO_ROOT/acceptance/bin/tengen.exe"
echo "== building $E2E_BIN"
go build -o "$E2E_BIN" .

echo "== running e2e driver"
E2E_BIN="$E2E_BIN" go run ./acceptance/e2e
