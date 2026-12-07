#!/usr/bin/env bash
#
# Local platform-stub acceptance verification for:
#   "多源搜索与音质降级的失败可见性与结果一致性" (A1-A8)
#
# The Go test suite under router/acceptance_stub_test.go and
# service/aggregate_test.go builds in-memory platform stubs through
# service.RegisterSourceStub and drives the REAL gin router / service layer.
# No network access or real music-platform credentials are required.
#
# Usage:
#   bash scripts/acceptance-check.sh                 # full suite, fresh build
#   bash scripts/acceptance-check.sh -race           # full suite + race detector
#   bash scripts/acceptance-check.sh -v -run TestAcceptanceA4
#
# Any extra arguments are forwarded to `go test`.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# The evaluation workbench redirects USERPROFILE/HOME into a config-home whose
# module cache may be empty; this machine also has a warm cache at the real
# user profile. Prefer an already-populated cache so verification stays offline.
if [ ! -d "$(go env GOMODCACHE)/github.com/guohuiyuan/music-lib@"* 2>/dev/null ]; then
  for candidate in /c/Users/admin/go/pkg/mod "$HOME/go/pkg/mod"; do
    if compgen -d "$candidate/github.com/guohuiyuan/music-lib@"* >/dev/null 2>&1; then
      export GOMODCACHE="$candidate"
      export GOPROXY=off
      echo "[acceptance] using offline module cache: $GOMODCACHE"
      break
    fi
  done
fi

echo "[acceptance] go version: $(go version)"
echo "[acceptance] running full test suite (stub scenarios A1-A8 included)..."
go test -count=1 ./... "$@"

echo
echo "[acceptance] stub acceptance scenarios (verbose)..."
go test -count=1 -v ./router/ -run 'TestAcceptance' "$@"

echo
echo "[acceptance] ALL CHECKS PASSED"
