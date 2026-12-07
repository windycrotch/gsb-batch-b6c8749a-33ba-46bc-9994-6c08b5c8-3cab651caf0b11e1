# Cluster scale-down (缩容) — reproducible local scenarios

This guide documents the scale-down behaviour of the cluster rule engine and
provides a self-contained, local reproduction of the five acceptance scenarios.
No Kubernetes cluster, Valkey server, or `envtest` binary is required: the
scenarios drive the exact same predicates and engine helpers the operator uses
in production (`internal/ops/cluster/predicate.go`, `engine.go`).

## Behaviour contract

Scaling `spec.replicas.shards` down (e.g. 4 → 2) must satisfy:

1. **Slot migration before cleanup.** While any *target* shard still holds an
   `assigned`, `importing` or `migrating` slot, the engine must not delete any
   extra StatefulSet. Only once the migration has finished may
   `CommandCleanResource` run.
2. **Retry, don't re-plan.** If a node becomes unreachable or a slot flag regresses
   mid-migration, the already migrated slots stay on their destination shards and
   the migration is re-driven against the recorded plan. The engine never
   recomputes a fresh layout from the partial live state (which would restart the
   migration and never converge).
3. **Cancel keeps migrated slots.** If `shards` is set back to the original value
   while the extra shards exist, the slots that already moved stay where they
   landed. The operator must not roll the layout back to the initial ranges.
4. **Hot updates wait.** Password/ACL and config hot updates must not preempt an
   in-flight scale-down migration; they run on a later reconcile.
5. **Disconnected-but-intact protection.** When gossip connectivity is lost but
   every slot is still owned locally, scale-down neither migrates slots nor forces
   a failover; it waits for reconnection.

## Implementation map

| Concern | Location |
|---|---|
| Scale-down decision (`Wait`/`Migrate`/`Cleanup`) | `DecideScaleDown`, `CanCleanupExtraShards`, `predicate.go` |
| "Provably slotless" (strict, no answer ⇒ not empty) | `ShardSlotlessVerified`, `predicate.go` |
| Slot ownership that keeps importing/migrating slots | `ShardSlotsIncludingMoving`, `AllSlotsOwned`, `predicate.go` |
| In-flight migration detection (status + live flags + unverifiable extras) | `SlotMigrationInProgress`, `predicate.go` |
| Cancel-preserves-layout | `ShouldPreserveMigratedLayout`, `predicate.go` |
| Hot-update gating | `ScaleDownInProgress`, `engine.go` `check_1` |
| Engine scale-down branch | `engine.go` `check_4` (4.3) |
| Plan stability / cancel folding | `engine.go` `allocateSlots` |
| Deletion guard in the actor | `actor_clean_resource.go` |

## Reproduce locally

```bash
# From the repository root.
go test ./internal/ops/cluster -run TestScaleDown -v
go test ./internal/ops/cluster -run 'TestShardSlotlessVerified|TestSlotMigrationInProgress|TestCanCleanupExtraShards|TestDecideScaleDownOrdering' -v
```

Or run `docs/examples/scale-down/run.sh`, which wraps the commands above.

### The five scenarios (unit tests)

| # | Scenario | Test |
|---|---|---|
| 1 | Normal scale-down 4 → 2 | `TestScaleDownNormalFlow` |
| 2 | Mid-migration failure + retry without full reassign | `TestScaleDownMigrationFailureRetriesWithoutFullReassign` |
| 3 | Scale-down cancelled after slots moved | `TestScaleDownCancelledKeepsMigratedSlots` |
| 4 | Concurrent hot update is deferred | `TestScaleDownBlocksConcurrentHotUpdate` |
| 5 | Disconnected-but-intact: wait, no migrate/failover | `TestScaleDownDisconnectedButIntactWaits` |

Plus predicate-level checks: `TestShardSlotlessVerified`,
`TestSlotMigrationInProgressSeesTargetImporting`,
`TestSlotMigrationInProgressFromStatus`, `TestCanCleanupExtraShardsRequiresAll`,
`TestDecideScaleDownOrdering`, `TestAllocateSlotsPreservesLayoutAfterCancel`,
`TestAllocateSlotsKeepsPlanDuringMigration`.

## Live end-to-end (optional)

On a Kind cluster with the operator installed, scale down a sample cluster and
watch the phase/message:

```bash
kubectl -n default patch vkc demo --type=merge \
  -p '{"spec":{"replicas":{"shards":2}}}'

# Phase stays Rebalancing until slots finish moving; only then do the extra
# StatefulSets disappear.
kubectl -n default get vkc demo -w
kubectl -n default get sts
```

Expected: while `status.phase` is `Rebalancing` (or `status.shards` still lists
`SlotMigrating`/`SlotImporting`), `demo-2` and `demo-3` StatefulSets continue to
exist. They are deleted only after the cluster reports all slots assigned on the
two remaining shards.

To exercise cancellation, patch `shards` back to `4` while the migration is in
progress; the destination shards keep the extra slots and the emptied shard is
not refilled by a full reassignment.

To exercise disconnect protection, restart all pods of a cluster whose slots are
intact and immediately scale down. The operator re-MEETs and waits; it does not
reassign slots or fail over.
