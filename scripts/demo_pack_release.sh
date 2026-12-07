#!/usr/bin/env bash
# demo_pack_release.sh - Repeatable local sample for the atomic SQLite pack
# release mechanism (internal/packrelease).
#
# Prepares two/three generations of pack files in a fresh temporary directory
# and simulates a successful switch, a failed-switch rollback and a switch
# concurrent with an in-flight download. Exits non-zero if any invariant fails.
#
# Usage:
#   bash scripts/demo_pack_release.sh
set -euo pipefail

# Run from the repository root regardless of the caller's working directory.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

exec go run ./examples/packrelease-demo "$@"
