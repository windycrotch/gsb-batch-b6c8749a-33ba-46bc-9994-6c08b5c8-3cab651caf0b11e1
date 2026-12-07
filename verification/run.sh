#!/usr/bin/env bash
#
# Reproducible end-to-end verification for the blog cache-consistency fix.
#
# What it does:
#   1. Starts MongoDB 7, PostgreSQL 18 (with the auth schema/roles seed),
#      two Redis instances and NATS via verification/docker-compose.verify.yml
#      (host ports 27019/5433/6381/6382/4223/4224).
#   2. Generates the RSA keypair the auth service uses for JWTs (git-ignored).
#   3. Writes local .env files for both Go services (git-ignored).
#   4. Builds and starts auth_service (:8010) and blog_service (:8011) directly
#      on the host — the real HTTP entry points with the real auth/NATS chain.
#   5. Runs verification/e2e: normal lifecycle, concurrency races, Redis
#      outage/recovery (the harness itself drives docker fault injection).
#   6. Boot-restart phase: stops Redis, restarts the blog process, and asserts
#      reader endpoints still serve correct database content.
#   7. Tears down processes and containers on exit.
#
# Usage:  bash verification/run.sh
# Optional env: KEEP_STACK=1 (leave containers running after the run),
#               SKIP_BOOTDOWN=1, GOPROXY=...
#
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$SCRIPT_DIR/.." && pwd)"
VER="$REPO/verification"
RUN="$VER/runtime"
BIN="$RUN/bin"
LOGDIR="$RUN/logs"
COMPOSE="docker compose -f $VER/docker-compose.verify.yml -p cacheverify"

mkdir -p "$BIN" "$LOGDIR"

EXT=""
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) EXT=".exe" ;;
esac

export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOSUMDB="${GOSUMDB:-off}"

E2E_RC=0
BOOT_RC=0

log() { printf '\n[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

stop_pid_file() {
  local pidfile="$1" img="$2"
  if [ -f "$pidfile" ]; then
    local pid
    pid="$(cat "$pidfile" 2>/dev/null || true)"
    if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
    rm -f "$pidfile"
  fi
  if [ "$EXT" = ".exe" ] && [ -n "$img" ]; then
    taskkill //F //IM "$img" //T >/dev/null 2>&1 || true
  fi
}

cleanup() {
  log "cleaning up service processes and verification containers"
  stop_pid_file "$RUN/blog.pid" "blog$EXT"
  stop_pid_file "$RUN/auth.pid" "auth$EXT"
  if [ "${KEEP_STACK:-0}" != "1" ]; then
    $COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
  else
    echo "KEEP_STACK=1: containers left running (use: docker compose -f $VER/docker-compose.verify.yml -p cacheverify down -v)"
  fi
}
trap cleanup EXIT

wait_http() {
  local url="$1" tries="${2:-90}"
  local i
  for i in $(seq 1 "$tries"); do
    if curl -sf --noproxy '*' --max-time 3 "$url" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  return 1
}

# start_healthy starts a host-run Go service and waits for its health endpoint.
# If the process panics during startup (e.g. a transient NATS handshake timeout
# on a heavily loaded shared host), it restarts the service up to 3 times.
start_healthy() {
  local name="$1" dir="$2" bin="$3" logf="$4" pidf="$5" url="$6"
  local attempt pid i img
  img="$(basename "$bin")"
  for attempt in 1 2 3; do
    log "  starting $name (attempt $attempt/3)"
    ( cd "$dir" && exec "$bin" ) >"$logf" 2>&1 &
    pid=$!
    echo "$pid" > "$pidf"
    for i in $(seq 1 75); do
      if curl -sf --noproxy '*' --max-time 3 "$url" >/dev/null 2>&1; then
        echo "  $name healthy on attempt $attempt"
        return 0
      fi
      if ! kill -0 "$pid" 2>/dev/null; then
        echo "  $name process exited early on attempt $attempt; log tail:"
        tail -12 "$logf" 2>/dev/null | sed 's/^/    /' || true
        break
      fi
      sleep 1
    done
    kill "$pid" 2>/dev/null || true
    if [ "$EXT" = ".exe" ]; then
      taskkill //F //IM "$img" //T >/dev/null 2>&1 || true
    fi
    sleep 2
  done
  echo "ERROR: $name did not become healthy after 3 attempts; last log lines:"
  tail -50 "$logf" 2>/dev/null || true
  return 1
}

wait_container_healthy() {
  local c="$1" tries="${2:-45}" i s
  for i in $(seq 1 "$tries"); do
    s="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$c" 2>/dev/null || echo missing)"
    if [ "$s" = "healthy" ]; then
      echo "  $c is healthy"
      return 0
    fi
    sleep 2
  done
  echo "  WARNING: $c did not report healthy (last status: $s)"
  return 1
}

# ---------------------------------------------------------------------------
log "1/7 resetting and starting verification infrastructure"
$COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
if ! $COMPOSE up -d; then
  echo "ERROR: docker compose up failed"
  exit 2
fi

wait_container_healthy verify-mongo || { echo "mongo not ready"; exit 2; }
wait_container_healthy verify-postgres || { echo "postgres not ready"; exit 2; }
wait_container_healthy verify-redis-auth || { echo "redis-auth not ready"; exit 2; }
wait_container_healthy verify-redis-blog || { echo "redis-blog not ready"; exit 2; }

# NATS exposes its monitoring endpoint on host port 4224; the same server
# listens for clients on 4223. This is a hard prerequisite: both Go services
# panic at startup if NATS is unreachable.
nats_ready=0
for i in $(seq 1 45); do
  if curl -sf --noproxy '*' --max-time 2 http://127.0.0.1:4224/healthz >/dev/null 2>&1; then
    echo "  verify-nats monitoring endpoint ready"
    nats_ready=1
    break
  fi
  sleep 1
done
if [ "$nats_ready" != "1" ]; then
  echo "ERROR: NATS did not become ready; verify-nats logs:"
  docker logs verify-nats 2>&1 | tail -30 || true
  exit 2
fi

# ---------------------------------------------------------------------------
log "2/7 generating RSA keypair for the auth service (git-ignored keys/)"
if [ ! -f "$REPO/auth_service/keys/private.pem" ]; then
  openssl genrsa -out "$REPO/auth_service/keys/private.pem" 2048 >/dev/null 2>&1
fi
if [ ! -f "$REPO/auth_service/keys/public.pem" ]; then
  openssl rsa -in "$REPO/auth_service/keys/private.pem" -pubout -out "$REPO/auth_service/keys/public.pem" >/dev/null 2>&1
fi
[ -s "$REPO/auth_service/keys/private.pem" ] && [ -s "$REPO/auth_service/keys/public.pem" ] || { echo "ERROR: RSA key generation failed"; exit 2; }

# ---------------------------------------------------------------------------
log "3/7 writing local .env files for the host-run services"
cat > "$REPO/auth_service/.env" <<'EOF'
GO_MODE=release
SERVER_HOST=127.0.0.1
SERVER_PORT=8010
DB_HOST=127.0.0.1
DB_PORT=5433
DB_NAME=auth_e2e
DB_USER=postgres
DB_USER_PWD=changeit
DB_MIN_POOL_SIZE=1
DB_MAX_POOL_SIZE=5
DB_QUERY_TIMEOUT_SEC=30
REDIS_HOST=127.0.0.1
REDIS_PORT=6381
REDIS_PASSWORD=changeit
REDIS_DB=1
NATS_URL=nats://127.0.0.1:4223
NATS_SERVICE_NAME=auth
NATS_SERVICE_VERSION=1.0.0
NATS_TIMEOUT_SEC=30
ACCESS_TOKEN_VALIDITY_SEC=172800
REFRESH_TOKEN_VALIDITY_SEC=604800
TOKEN_ISSUER=api.goserve.afteracademy.com
TOKEN_AUDIENCE=goserve.afteracademy.com
RSA_PRIVATE_KEY_PATH=keys/private.pem
RSA_PUBLIC_KEY_PATH=keys/public.pem
EOF

cat > "$REPO/blog_service/.env" <<'EOF'
GO_MODE=release
SERVER_HOST=127.0.0.1
SERVER_PORT=8011
DB_HOST=127.0.0.1
DB_PORT=27019
DB_NAME=blog_e2e
DB_USER=blog_e2e_user
DB_USER_PWD=changeit
DB_MIN_POOL_SIZE=1
DB_MAX_POOL_SIZE=5
DB_QUERY_TIMEOUT_SEC=30
REDIS_HOST=127.0.0.1
REDIS_PORT=6382
REDIS_PASSWORD=changeit
REDIS_DB=2
NATS_URL=nats://127.0.0.1:4223
NATS_SERVICE_NAME=blog
NATS_SERVICE_VERSION=1.0.0
NATS_TIMEOUT_SEC=30
EOF

# ---------------------------------------------------------------------------
log "4/7 building services and the E2E harness"
( cd "$REPO/auth_service" && go build -o "$BIN/auth$EXT" ./cmd ) || { echo "ERROR: auth build failed"; exit 2; }
( cd "$REPO/blog_service" && go build -o "$BIN/blog$EXT" ./cmd ) || { echo "ERROR: blog build failed"; exit 2; }
( cd "$VER/e2e" && go build -o "$BIN/e2e$EXT" . ) || { echo "ERROR: e2e build failed"; exit 2; }

# ---------------------------------------------------------------------------
log "5/7 starting auth (:8010) and blog (:8011) services"
if ! start_healthy auth "$REPO/auth_service" "$BIN/auth$EXT" "$LOGDIR/auth.log" "$RUN/auth.pid" "http://127.0.0.1:8010/health"; then
  exit 2
fi
if ! start_healthy blog "$REPO/blog_service" "$BIN/blog$EXT" "$LOGDIR/blog.log" "$RUN/blog.pid" "http://127.0.0.1:8011/health"; then
  exit 2
fi

# Give NATS subscription groups a moment to settle after controller mounting.
sleep 3

# ---------------------------------------------------------------------------
log "6/7 running HTTP verification suites (normal / concurrency / failure)"
"$BIN/e2e$EXT" \
  -auth-base "http://127.0.0.1:8010" \
  -blog-base "http://127.0.0.1:8011" \
  -state-file "$RUN/state.json" \
  -blog-log "$LOGDIR/blog.log" \
  -redis-container verify-redis-blog \
  -pg-container verify-postgres \
  2>&1 | tee "$RUN/e2e-report.log"
E2E_RC=${PIPESTATUS[0]}
echo "  main suites exit code: $E2E_RC (report: $RUN/e2e-report.log)"

# ---------------------------------------------------------------------------
if [ "${SKIP_BOOTDOWN:-0}" != "1" ]; then
  log "7/7 boot-restart recovery: stop Redis, restart blog, verify DB fallback"
  $COMPOSE stop verify-redis-blog >/dev/null 2>&1 || true
  stop_pid_file "$RUN/blog.pid" "blog$EXT"
  sleep 2
  if start_healthy blog "$REPO/blog_service" "$BIN/blog$EXT" "$LOGDIR/blog.log" "$RUN/blog.pid" "http://127.0.0.1:8011/health"; then
    echo "  restarted blog healthy with Redis stopped"
    sleep 2
    "$BIN/e2e$EXT" -bootdown \
      -blog-base "http://127.0.0.1:8011" \
      -state-file "$RUN/state.json" \
      2>&1 | tee "$RUN/bootdown-report.log"
    BOOT_RC=${PIPESTATUS[0]}
  else
    echo "ERROR: restarted blog did not become healthy; blog log tail:"
    tail -60 "$LOGDIR/blog.log" 2>/dev/null || true
    BOOT_RC=2
  fi
  echo "  bootdown phase exit code: $BOOT_RC (report: $RUN/bootdown-report.log)"
  $COMPOSE start verify-redis-blog >/dev/null 2>&1 || true
else
  log "7/7 SKIP_BOOTDOWN=1, skipping boot-restart phase"
fi

log "verification finished"
echo "Reports:"
echo "  $RUN/e2e-report.log"
[ -f "$RUN/bootdown-report.log" ] && echo "  $RUN/bootdown-report.log"
echo "Service logs: $LOGDIR/"

if [ "$E2E_RC" -ne 0 ] || [ "$BOOT_RC" -ne 0 ]; then
  echo "RESULT: FAILURE (main=$E2E_RC bootdown=$BOOT_RC)"
  exit 1
fi
echo "RESULT: SUCCESS — all normal/concurrency/failure/bootdown invariants verified"
exit 0
