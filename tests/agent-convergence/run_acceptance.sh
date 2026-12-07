#!/usr/bin/env bash
# Reproducible local acceptance for the ovpn-agent convergence work.
#
# It (1) runs the agent + stats Go test suites (including the new convergence,
# concurrency and shutdown-drain tests), (2) builds the real ovpn-agent binary and the
# in-memory mock Xray gRPC server, and (3) drives the five endpoints through the Python
# acceptance driver against those real processes.
#
# Usage:
#   bash tests/agent-convergence/run_acceptance.sh
#
# Environment: any normal Go environment (module cache / GOPROXY) applies. The script
# never touches the host Xray or Docker; the mock Xray listens on 127.0.0.1 only and all
# ports are chosen free at runtime.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BIN_DIR="${SCRIPT_DIR}/.bin"
mkdir -p "${BIN_DIR}"

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) EXE_SUFFIX=".exe" ;;
  *) EXE_SUFFIX="" ;;
esac

AGENT_BIN="${BIN_DIR}/ovpn-agent${EXE_SUFFIX}"
MOCK_BIN="${BIN_DIR}/mockxray${EXE_SUFFIX}"
PYTHON_BIN="${PYTHON:-python}"

cd "${REPO_ROOT}"

echo "== [1/3] Go unit + convergence tests =="
go test ./cmd/ovpn-agent/ ./internal/stats/ -count=1

echo "== [2/3] build agent and mock Xray =="
go build -o "${AGENT_BIN}" ./cmd/ovpn-agent
go build -o "${MOCK_BIN}" ./tests/agent-convergence/mockxray

echo "== [3/3] end-to-end agent instance acceptance =="
# -B: do not write .pyc; the driver is stdlib-only.
"${PYTHON_BIN}" -B "${SCRIPT_DIR}/acceptance_driver.py" \
  --agent-bin "${AGENT_BIN}" \
  --mock-bin "${MOCK_BIN}"

echo "Acceptance run complete."
