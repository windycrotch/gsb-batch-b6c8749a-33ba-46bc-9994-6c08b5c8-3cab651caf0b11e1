#!/usr/bin/env bash
#
# verify_atomic_reload.sh — local, self-contained verification that a
# configuration change is applied atomically.
#
# It builds the exporter, starts a controllable local subscription server and
# the exporter daemon, then drives three paths and asserts observable
# convergence from the /metrics endpoint:
#
#   A. Success path   — valid refresh grows the tunnel set; the configuration
#                       generation advances and every tunnel exposes metrics.
#   B. Failure path   — a 503 outage keeps the last-good tunnels, ports and
#                       success timestamp, while up=0 and the error counter
#                       grows; a malformed candidate is rejected without
#                       dropping the running set or advancing the generation.
#   C. Concurrency    — file reloads and scheduled refreshes fired together are
#                       serialized: one tunnel set, no duplicate SOCKS
#                       listeners, monotonic generation, no apply errors.
#
# Requirements: Go toolchain, Python 3, curl, and a POSIX-ish shell (works in
# Git Bash on Windows). All traffic stays on 127.0.0.1; no external network is
# needed except the Go module proxy on first build.
#
# Overridable: HTTP_PORT, STATIC_SOCKS_PORT, GOPROXY.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
WORK_DIR="$(mktemp -d)"
HTTP_PORT="${HTTP_PORT:-19273}"
STATIC_SOCKS_PORT="${STATIC_SOCKS_PORT:-18080}"
SUB_PORT="$((HTTP_PORT + 1000))"
METRICS_URL="http://127.0.0.1:${HTTP_PORT}/metrics"
export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"

EXPORTER_BIN="${WORK_DIR}/xray-health-exporter"
[[ "$(uname -s)" == MINGW* || "$(uname -s)" == CYGWIN* || "$(uname -s)" == MSYS* ]] && EXPORTER_BIN="${EXPORTER_BIN}.exe"

CONFIG_FILE="${WORK_DIR}/config.yaml"
MODE_FILE="${WORK_DIR}/mode"
NATIVE_FILE="${WORK_DIR}/static.json"
EXPORTER_LOG="${WORK_DIR}/exporter.log"
SUB_LOG="${WORK_DIR}/subscription.log"
SUB_PID=""
EXPORTER_PID=""
FAILURES=0

# win_path returns a Windows-style path (drive letter, forward slashes) for
# native Windows processes (python.exe, the Go binary) when cygpath is
# available, and the original path elsewhere (Linux/macOS, plain Git Bash).
win_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -m "$1"
    else
        printf '%s' "$1"
    fi
}

# stop_pid terminates a background process and, on Windows, its whole process
# tree, because a plain kill does not reliably reach native child processes.
stop_pid() {
    local pid="$1"
    [[ -z "${pid}" ]] && return 0
    if command -v taskkill >/dev/null 2>&1; then
        taskkill //PID "${pid}" //F //T >/dev/null 2>&1 || kill "${pid}" 2>/dev/null || true
    else
        kill "${pid}" 2>/dev/null || true
    fi
}

cleanup() {
    stop_pid "${EXPORTER_PID}"
    stop_pid "${SUB_PID}"
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

step() { printf '\n=== %s ===\n' "$*"; }

fail() {
    FAILURES=$((FAILURES + 1))
    printf 'ASSERT FAILED: %s\n' "$*" >&2
}

# scrape curls the metrics endpoint; connection failures during readiness
# polling are expected and must stay silent (they yield an empty result).
scrape() { curl -fsS --max-time 5 "${METRICS_URL}" 2>/dev/null; }

# metric_value <promql-ish name{labels}> — extract the value of one series.
metric_value() {
    local selector="$1"
    local name="${selector%%\{*}"
    local label_part="${selector#*\{}"
    label_part="${label_part%\}}"
    scrape | awk -v name="${name}" -v wanted="${label_part}" '
        $1 ~ ("^" name "(\\{|$)") {
            line=$0
            sub(/^[^{]*\{?/, "", line)
            sub(/\}.*$/, "", line)
            n=split(line, pairs, ",")
            split(wanted, want_pairs, ",")
            ok=1
            for (i=1; i<=length(want_pairs); i++) {
                found=0
                for (j=1; j<=n; j++) if (pairs[j] == want_pairs[j]) { found=1; break }
                if (!found) { ok=0; break }
            }
            if (ok) { print $NF; exit }
        }'
}

# count_series <metric family name> — number of exposed labeled series.
count_series() {
    scrape | grep -c "^$1{" || true
}

# counter_value <metric family name> — value of a label-less counter/gauge.
counter_value() {
    scrape | awk -v name="$1" '$1 == name { print $2; exit }'
}

# generation — current applied configuration generation (a label-less gauge).
generation() { counter_value "xray_exporter_config_generation"; }

wait_for() {
    local description="$1"; shift
    local deadline=$((SECONDS + 20))
    until "$@"; do
        if (( SECONDS >= deadline )); then
            fail "${description} (timeout)"
            return 0
        fi
        sleep 0.5
    done
}

# Predicates run in this same shell (so helper functions stay visible) and
# return 0/1 for wait_for. Empty scrapes are treated as "not there yet".
series_count_is() { # <metric family> <expected count>
    local actual
    actual="$(count_series "$1")"
    [[ "${actual:-0}" == "$2" ]]
}

metric_is() { # <selector> <expected value>
    [[ "$(metric_value "$1")" == "$2" ]]
}

metric_gt() { # <selector> <minimum exclusive>
    local actual
    actual="$(metric_value "$1")"
    [[ -n "${actual}" ]] && awk "BEGIN{exit !(${actual} > $2)}"
}

counter_gt() { # <metric family> <minimum exclusive>
    local actual
    actual="$(counter_value "$1")"
    [[ -n "${actual}" ]] && awk "BEGIN{exit !(${actual} > $2)}"
}

generation_gt() { counter_gt "xray_exporter_config_generation" "$1"; }

port_listening() {
    local port="$1"
    if command -v netstat >/dev/null 2>&1; then
        netstat -an | grep -E "[:.]${port}[[:space:]].*LISTEN" >/dev/null 2>&1
    else
        (echo >"/dev/tcp/127.0.0.1/${port}") >/dev/null 2>&1
    fi
}

# count_listeners <port> — number of distinct LISTENING sockets on that port.
count_listeners() {
    local port="$1"
    netstat -an 2>/dev/null | grep -E "[:.]${port}[[:space:]].*LISTEN" | wc -l | tr -d ' '
}

single_listener_on() { # <port>
    [[ "$(count_listeners "$1")" -eq 1 ]]
}

# rewrite the config file, which the fsnotify watcher turns into a hot reload.
rewrite_config() {
    cat >"${CONFIG_FILE}" <<YAML
defaults:
  check_url: "http://127.0.0.1:${SUB_PORT}/healthz"
  check_interval: "2s"
  check_timeout: "3s"
tunnels:
  - name: static
    xray_config_file: "${WIN_NATIVE_FILE}"
    socks_port: ${STATIC_SOCKS_PORT}
subscriptions:
  - name: lab
    url: "http://127.0.0.1:${SUB_PORT}/sub"
    update_interval: "1s"
YAML
}

set_mode() { printf '%s' "$1" >"${MODE_FILE}"; }

# require is the fatal variant of wait_for for bootstrap prerequisites: if a
# lab process never becomes reachable, continuing can only produce noise.
require() {
    local description="$1"; shift
    local deadline=$((SECONDS + 20))
    until "$@"; do
        if (( SECONDS >= deadline )); then
            echo "FATAL: ${description} never became ready" >&2
            echo "--- subscription server log ---" >&2
            cat "${SUB_LOG}" >&2 || true
            echo "--- exporter log ---" >&2
            cat "${EXPORTER_LOG}" >&2 || true
            exit 1
        fi
        sleep 0.5
    done
}

process_alive() { kill -0 "$1" 2>/dev/null; }

# ---------------------------------------------------------------------------
step "build exporter and start lab processes"

(
    cd "${REPO_ROOT}"
    go build -o "${EXPORTER_BIN}" ./cmd/exporter
)

cat >"${NATIVE_FILE}" <<'JSON'
{"outbounds":[{"protocol":"freedom","tag":"static-out"}]}
JSON

# Native Windows processes do not understand MSYS-style /d/... paths; hand
# them Windows-style paths while bash keeps using the portable WORK_DIR form.
WIN_MODE_FILE="$(win_path "${MODE_FILE}")"
WIN_CONFIG_FILE="$(win_path "${CONFIG_FILE}")"
WIN_NATIVE_FILE="$(win_path "${NATIVE_FILE}")"
WIN_SUB_SCRIPT="$(win_path "${SCRIPT_DIR}/subscription_server.py")"

set_mode valid
python -I "${WIN_SUB_SCRIPT}" --port "${SUB_PORT}" --mode-file "${WIN_MODE_FILE}" >"${SUB_LOG}" 2>&1 &
SUB_PID=$!
require "subscription server (pid ${SUB_PID})" curl -fsS --max-time 5 "http://127.0.0.1:${SUB_PORT}/healthz" >/dev/null 2>&1
if ! process_alive "${SUB_PID}"; then
    echo "FATAL: subscription server exited at startup" >&2
    cat "${SUB_LOG}" >&2
    exit 1
fi

rewrite_config
LISTEN_ADDR="127.0.0.1:${HTTP_PORT}" CONFIG_FILE="${WIN_CONFIG_FILE}" "${EXPORTER_BIN}" >"${EXPORTER_LOG}" 2>&1 &
EXPORTER_PID=$!

require "exporter metrics endpoint" curl -fsS --max-time 5 "${METRICS_URL}" >/dev/null 2>&1
require "initial tunnel set (static + 1 subscription)" series_count_is xray_tunnel_up 2
GEN_0="$(generation)"
if [[ -z "${GEN_0}" || "${GEN_0%.*}" -lt 1 ]]; then fail "initial generation missing"; fi
require "static SOCKS port" port_listening "${STATIC_SOCKS_PORT}"
echo "initial generation=${GEN_0}, tunnel series=$(count_series xray_tunnel_up)"

# ---------------------------------------------------------------------------
step "A. success path — valid refresh grows the set atomically"

set_mode twin
# The 1s scheduled refresh fetches the new payload; touching the file also
# enqueues a reload, proving both triggers converge on the same new set.
rewrite_config
wait_for "tunnel set to grow to 3 (static + 2 subscription)" series_count_is xray_tunnel_up 3
wait_for "generation to advance on successful apply" generation_gt "${GEN_0%.*}"
GEN_1="$(generation)"
wait_for "subscription to report up" metric_is 'xray_subscription_up{name="lab"}' 1
if [[ "$(count_series xray_tunnel_up)" -ne 3 ]]; then
    fail "expected 3 xray_tunnel_up series"
fi
if ! port_listening "${STATIC_SOCKS_PORT}"; then
    fail "static tunnel port disappeared during a successful refresh"
fi
echo "success path converged: generation ${GEN_0} -> ${GEN_1}, tunnels=3"

# ---------------------------------------------------------------------------
step "B1. failure path — 503 outage retains last-good state"

LAST_SUCCESS_BEFORE="$(metric_value 'xray_subscription_last_success_timestamp{name="lab"}')"
ERR_BEFORE="$(metric_value 'xray_subscription_refresh_errors_total{name="lab"}')"
set_mode error
rewrite_config
wait_for "refresh error counter to grow" metric_gt 'xray_subscription_refresh_errors_total{name="lab"}' "${ERR_BEFORE:-0}"
sleep 2  # let one further scheduled refresh also fail
wait_for "subscription to report down" metric_is 'xray_subscription_up{name="lab"}' 0
if [[ "$(metric_value 'xray_subscription_last_success_timestamp{name="lab"}')" != "${LAST_SUCCESS_BEFORE}" ]]; then
    fail "last-success timestamp moved on failed refresh"
fi
if [[ "$(metric_value 'xray_subscription_servers{name="lab"}')" != "2" ]]; then
    fail "last-good server count was not retained"
fi
if [[ "$(count_series xray_tunnel_up)" -ne 3 ]]; then
    fail "failed refresh removed working tunnel metrics"
fi
# The last-good candidate is identical to the running set, so not a single
# tunnel is replaced: the generation must stay exactly frozen (not merely
# monotonic). That is the observable proof no working tunnel was torn down.
if [[ "$(generation)" != "${GEN_1}" ]]; then
    fail "generation changed during outage: got $(generation), want frozen ${GEN_1}"
fi
if ! port_listening "${STATIC_SOCKS_PORT}"; then
    fail "working SOCKS port was released by the failed refresh"
fi
echo "outage path held: generation frozen at ${GEN_1}, last_success frozen, servers=2, ports intact"

# ---------------------------------------------------------------------------
step "B2. failure path — malformed candidate is rejected, running set intact"

set_mode malformed
rewrite_config
RELOAD_ERR_BEFORE="$(counter_value xray_exporter_config_reload_errors_total)"
wait_for "a reload error to be recorded for the rejected candidate" counter_gt xray_exporter_config_reload_errors_total "${RELOAD_ERR_BEFORE:-0}"
sleep 2
if [[ "$(generation)" != "${GEN_1}" ]]; then
    fail "rejected malformed candidate advanced the generation"
fi
if [[ "$(count_series xray_tunnel_up)" -ne 3 ]]; then
    fail "rejected candidate changed the running tunnel set"
fi
if ! port_listening "${STATIC_SOCKS_PORT}"; then
    fail "rejected candidate released a working port"
fi
# Recovery applies cleanly using the same last-good baseline.
set_mode twin
rewrite_config
wait_for "subscription to recover to up=1" metric_is 'xray_subscription_up{name="lab"}' 1
echo "rejection path held: no half-applied set, recovery converged"

# ---------------------------------------------------------------------------
step "C. concurrency path — reloads and refreshes serialize and converge"

GEN_C_BEFORE="$(generation)"
# Flip the source back to the single-server payload. Then fire several file
# writes from separate processes inside a tight window; the fsnotify watcher
# and the 1s subscription tick all enter the same reloadMu queue, so none can
# apply the config twice at the same time and the set converges without torn
# state. Separate processes (not shell background jobs) keep this portable on
# Git Bash, where waiting on native child jobs can hang.
set_mode valid
for _ in 1 2 3 4 5 6; do
    ( cat >"${CONFIG_FILE}" <<YAML
defaults:
  check_url: "http://127.0.0.1:${SUB_PORT}/healthz"
  check_interval: "2s"
  check_timeout: "3s"
tunnels:
  - name: static
    xray_config_file: "${WIN_NATIVE_FILE}"
    socks_port: ${STATIC_SOCKS_PORT}
subscriptions:
  - name: lab
    url: "http://127.0.0.1:${SUB_PORT}/sub"
    update_interval: "1s"
YAML
    ) &
done
# Give the concurrent writes a brief moment to land without waiting on native
# child process groups (which can block on Git Bash); convergence is verified
# below by polling, so a missed wait cannot hang the script.
sleep 1
# The valid (single-server) refresh lands through the same serialized queue,
# converging the set back to static + 1 subscription without any torn state.
wait_for "concurrent reloads to converge on 2 tunnels" series_count_is xray_tunnel_up 2
wait_for "exactly one SOCKS listener to remain" single_listener_on "${STATIC_SOCKS_PORT}"

GEN_C_AFTER="$(generation)"
if awk "BEGIN{exit !(${GEN_C_AFTER} > ${GEN_C_BEFORE})}"; then :; else
    fail "generation did not advance through serialized reloads"
fi
if ! grep -q "applied tunnel configuration" "${EXPORTER_LOG}"; then
    fail "no observable apply log lines"
fi
if grep -Eq "address already in use|Only one usage of each socket address" "${EXPORTER_LOG}"; then
    fail "a concurrent apply double-bound a SOCKS port"
fi
echo "concurrency path converged: generation ${GEN_C_BEFORE} -> ${GEN_C_AFTER}, one listener, two tunnels"

# ---------------------------------------------------------------------------
printf '\n================ SUMMARY ================\n'
if (( FAILURES == 0 )); then
    echo "PASS: success, failure and concurrency paths all converged atomically."
    echo "Artifacts (config, logs, mode file) were in: ${WORK_DIR}"
    exit 0
fi
echo "FAIL: ${FAILURES} assertion(s) failed. Exporter log: ${EXPORTER_LOG}" >&2
exit 1
