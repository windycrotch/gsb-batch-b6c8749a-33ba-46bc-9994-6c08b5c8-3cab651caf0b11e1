#!/usr/bin/env bash
# Runs the local end-to-end acceptance stack and driver.
#
# Topology: postgres, redis, fake S3, API (behind an HTTPS terminator), worker.
# The API login cookie is Secure, so the driver talks to the API through TLS on
# https://127.0.0.1:8443, the same way a browser on HTTPS would.
#
# Usage: scripts/run_acceptance.sh [all|happy|retry|cancel|push|restart]
set -euo pipefail

COMPOSE_FILE="docker-compose.acceptance.yml"
PROJECT="dekho-acceptance"
SCENARIO="${1:-all}"

# Git Bash on Windows rewrites container paths like /app/... into host paths.
# Disable that so `docker compose run ... /app/.acceptance/bin/migrateup`
# reaches the container unchanged.
export MSYS_NO_PATHCONV=1

cleanup() {
  echo "Tearing down acceptance stack..."
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> Building acceptance image and host tools"
./scripts/build_acceptance.sh

echo "==> Generating TLS certificate"
mkdir -p .acceptance/tls
go run ./testtools/gencert -dir .acceptance/tls

echo "==> Starting core stack"
CORE="dekho-eval-postgres dekho-eval-redis dekho-eval-s3"
# Bring up Postgres/Redis first, migrate, then everything else. `--wait` alone
# would start the API against an empty schema.
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d dekho-eval-postgres dekho-eval-redis dekho-eval-s3
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d --wait $CORE

echo "==> Applying migrations"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" run --rm --no-deps \
  dekho-eval-api /app/.acceptance/bin/migrateup \
  -dsn "postgres://dekho:dekho@dekho-eval-postgres:5432/dekho?sslmode=disable" \
  -dir /app/database/migrations

echo "==> Starting API, worker and TLS terminator"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d --wait dekho-eval-api dekho-eval-worker dekho-eval-tls

echo "==> Running driver (scenario=$SCENARIO)"
set +e
go run ./testtools/acceptance \
  -api "https://127.0.0.1:8443" \
  -redis "127.0.0.1:6379" \
  -dsn "postgres://dekho:dekho@127.0.0.1:5432/dekho?sslmode=disable" \
  -worker dekho-eval-worker -api-container dekho-eval-api -scenario "$SCENARIO"
status=$?
set -e

echo "==> Driver exit status: $status"
exit "$status"
