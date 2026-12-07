#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Paulo Almeida <almeidapaulopt@gmail.com>
# SPDX-License-Identifier: MIT
#
# Local self-made reproduction for the proxy lifecycle hardening task.
#
# It runs, with the race detector, the acceptance sample
# (internal/proxymanager/lifecycle_acceptance_test.go) together with the
# existing concurrency/lifecycle regression guards. The acceptance tests
# reproduce, using in-package instrumented doubles and real loopback
# listeners:
#
#   A. ordered destruction  (listener -> TLS cache -> DNS/TLS domains -> metrics)
#   B. no status events after a destroyed proxy's terminal event
#   C. StopAllProxies converges an in-flight create and releases its resources
#   D. real HTTP/HTTPS traffic during destruction never hits a stopped cache
#   E. concurrent same-host replacement + shutdown, repeated destruction,
#      and metric final values
#
# Usage:
#   scripts/repro-lifecycle.sh           # race + verbose, focused set
#   scripts/repro-lifecycle.sh all       # race + full proxymanager package
#
# The script must be run from the repository root (it cds there itself).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

PKG="./internal/proxymanager"

if [[ "${1:-focused}" == "all" ]]; then
  echo "==> Running the full ${PKG} test suite with -race"
  exec go test -race -count=1 "${PKG}"
fi

echo "==> Lifecycle acceptance reproduction (race + verbose)"
echo "    scenarios: ordered teardown, event finality, shutdown convergence,"
echo "    mid-destroy traffic, repeated destroy, concurrent replace+shutdown"
echo

go test -race -count=1 -v \
  -run 'TestAcceptanceLifecycle|TestBug[1-7]|TestTeardownProxy_TLSProviderClosedBeforeProxy|TestNewProxy_RegisterProxyFailure_LeaksProviderProxy|TestM1_|TestM2_|TestH1_|TestH2_' \
  "${PKG}"
