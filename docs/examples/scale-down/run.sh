#!/usr/bin/env bash
# Reproducible local acceptance run for the cluster scale-down flow.
#
# Runs the five scale-down scenarios plus the predicate-level checks. No
# Kubernetes cluster or Valkey server is needed: the tests drive the same
# predicates and engine helpers the operator uses in production.
#
# Usage: docs/examples/scale-down/run.sh
set -euo pipefail

cd "$(dirname "$0")/../../.."

echo "==> scale-down scenarios (normal, retry, cancel, hot update, disconnect)"
go test ./internal/ops/cluster -run TestScaleDown -v

echo "==> predicate-level checks"
go test ./internal/ops/cluster -run \
  'TestShardSlotlessVerified|TestSlotMigrationInProgress|TestCanCleanupExtraShards|TestDecideScaleDownOrdering|TestAllocateSlots' -v
