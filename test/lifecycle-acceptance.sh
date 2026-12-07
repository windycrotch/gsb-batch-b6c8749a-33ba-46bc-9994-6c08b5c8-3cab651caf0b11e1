#!/usr/bin/env bash
#
# Lifecycle acceptance suite for the Waveguide channel start/stop convergence
# contract (acceptance checks A1-A8).
#
# It runs the pkg/control tests, which use in-process recording fake
# service and orchestrator implementations (call counts + total order) and
# exercise:
#   A1 single stop -> exactly one EndStream / StopStream and state removal
#   A2 concurrent stops -> exactly-once notifications, all calls succeed
#   A3 consecutive heartbeat failures -> unified stop convergence
#   A4 stop during an in-flight heartbeat round -> join before end notices
#   A5 stop/restart same channel -> fresh StreamID and heartbeat state
#   A6 Shutdown stops every active channel and waits
#   A7 stopping an unknown channel is a successful no-op
#   A8 failing external end call is not retried and the channel converges
#
# No real external service or orchestrator is contacted. The control package
# is pure Go (the cgo/ffmpeg thumbnail decoder is wired separately from
# main.go), so this runs with a plain Go toolchain; -race is added when a C
# compiler is available.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_DIR}"

export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOSUMDB="${GOSUMDB:-off}"

RACE_FLAGS=()
if command -v gcc >/dev/null 2>&1 || command -v cc >/dev/null 2>&1; then
  RACE_FLAGS+=(-race)
fi

echo "Running channel lifecycle acceptance tests (race=${RACE_FLAGS[*]:-off})"
go test ./pkg/control/... -count=1 -timeout 300s "${RACE_FLAGS[@]}" -v "$@"
