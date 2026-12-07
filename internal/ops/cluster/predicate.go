/*
Copyright 2024 chideat.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cluster

import (
	"github.com/chideat/valkey-operator/api/core"
	"github.com/chideat/valkey-operator/pkg/slot"
	"github.com/chideat/valkey-operator/pkg/types"
)

// ShardAssignedSlots returns the union of slots owned by the shard's master-role
// nodes, read from each node's OWN cluster-nodes view (node.Slots()) WITHOUT requiring
// the node to currently see its peers. Unlike types.ClusterShard.Slots() — which is
// gated on node.IsJoined() and returns nil while peers are unreachable — this reflects
// the slots a shard actually owns even after a full restart when peers are still
// unreachable (stale nodes.conf IPs). The engine uses it so it does not mistake a
// disconnected-but-intact shard for a slotless one and trigger spurious slot
// reassignment.
func ShardAssignedSlots(shard types.ClusterShard) *slot.Slots {
	slots := slot.NewSlots()
	if shard == nil {
		return slots
	}
	for _, node := range shard.Nodes() {
		if node.Role() == core.NodeRoleMaster {
			if ns := node.Slots(); ns != nil {
				slots = slots.Union(ns)
			}
		}
	}
	return slots
}

// ShardHasMaster reports whether the shard has a master-role node that owns slots
// (assigned or importing), regardless of peer connectivity (IsJoined). It distinguishes
// a disconnected-but-intact master (its peers are unreachable, but it still owns its
// slots) from a genuinely missing master (dead pod / all replicas), for which failover
// remains appropriate.
func ShardHasMaster(shard types.ClusterShard) bool {
	if shard == nil {
		return false
	}
	for _, node := range shard.Nodes() {
		if node.Role() == core.NodeRoleMaster &&
			(node.Slots().Count(slot.SlotAssigned) > 0 || node.Slots().Count(slot.SlotImporting) > 0) {
			return true
		}
	}
	return false
}

// ShardNeedsScaling reports whether the StatefulSet of the shard still has to
// scale to replicasOfShard pods, the primary included: its last pod is not the
// one with index replicasOfShard-1. A pod missing in the middle is not reported;
// a StatefulSet does not leave such a gap.
func ShardNeedsScaling(shard types.ClusterShard, replicasOfShard int) bool {
	if shard == nil {
		return false
	}
	nodes := shard.Nodes()
	if len(nodes) == replicasOfShard {
		return false
	}
	if len(nodes) == 0 {
		return true
	}
	return nodes[len(nodes)-1].Index() != replicasOfShard-1
}

// IsDisconnectedButIntact reports whether the cluster has lost gossip connectivity
// (some node reports cluster_state != ok and cannot see its peers) while every slot is
// still owned locally by some master. In this state the only safe action is to (re-)MEET
// and wait for reconnection: reassigning slots or forcing failover on mutually-unreachable
// nodes creates epoch/slot conflicts that prevent convergence (and risk split-brain).
//
// A genuine slot loss (a dead master leaving slots uncovered) fails the IsFullfilled()
// check and is excluded, so legitimate failover/assignment still runs. Connected
// operations (rebalance / scale) have IsJoined()==true for all nodes and are excluded by
// the hasDisconnected term.
func IsDisconnectedButIntact(cluster types.ClusterInstance) bool {
	if cluster == nil {
		return false
	}
	hasDisconnected := false
	allSlots := slot.NewSlots()
	for _, shard := range cluster.Shards() {
		for _, node := range shard.Nodes() {
			if node.ID() == "" || node.IsTerminating() {
				continue
			}
			if !node.IsJoined() && node.ClusterInfo().ClusterState != "ok" {
				hasDisconnected = true
			}
			if node.Role() == core.NodeRoleMaster {
				if ns := node.Slots(); ns != nil {
					allSlots = allSlots.Union(ns)
				}
			}
		}
	}
	return hasDisconnected && allSlots.IsFullfilled()
}

// ShardSlotsIncludingMoving returns the union of the slots owned by the shard's
// master-role nodes, counting slots that are importing OR migrating as owned as
// well. slot.Slots.Union drops the importing bit (it only keeps the assigned
// bit), so a slot that has already been handed over to its destination but whose
// source flag is gone would look unassigned. During a migration that momentary
// gap makes the operator believe a slot is lost and reassign it, which prevents
// convergence. This helper keeps transient hand-over states owned.
func ShardSlotsIncludingMoving(shard types.ClusterShard) *slot.Slots {
	slots := slot.NewSlots()
	if shard == nil {
		return slots
	}
	for _, node := range shard.Nodes() {
		if node.Role() != core.NodeRoleMaster {
			continue
		}
		ns := node.Slots()
		if ns == nil {
			continue
		}
		for _, index := range ns.Slots(slot.SlotAssigned, slot.SlotImporting, slot.SlotMigrating) {
			_ = slots.Set(index, slot.SlotAssigned)
		}
	}
	return slots
}

// AllSlotsOwned reports whether every one of the 16384 slots is owned by some
// master, counting importing/migrating slots as owned. Unlike
// ClusterInstance.IsInService (which unions shard.Slots() and therefore loses
// importing slots during a hand-over), this is stable while a slot migration is
// in flight.
func AllSlotsOwned(cluster types.ClusterInstance) bool {
	if cluster == nil {
		return false
	}
	all := slot.NewSlots()
	for _, shard := range cluster.Shards() {
		all = all.Union(ShardSlotsIncludingMoving(shard))
	}
	return all.IsFullfilled()
}

// ShardSlotlessVerified reports whether the shard is proven to hold no slot of
// any status (assigned, importing or migrating). "Proven" is deliberately strict:
// the shard must have a master-role node with a known id that sees its peers
// (IsJoined) and returns a readable slot map. A master that is unreachable,
// terminating or whose slot view is missing returns false — the operator must
// never conclude "no slots" from the absence of an answer, because deleting a
// StatefulSet that still owns slots loses data.
func ShardSlotlessVerified(shard types.ClusterShard) bool {
	if shard == nil {
		return false
	}
	foundMaster := false
	for _, node := range shard.Nodes() {
		if node.Role() != core.NodeRoleMaster {
			continue
		}
		if node.ID() == "" || node.IsTerminating() {
			return false
		}
		foundMaster = true
		// Without a joined view we cannot know whether this node still holds the
		// slots or whether its peers already took them over.
		if !node.IsJoined() {
			return false
		}
		ns := node.Slots()
		if ns == nil {
			return false
		}
		// Count(SlotAssigned) includes SlotMigrating; Count(SlotImporting) covers
		// the destination side of an in-flight hand-over.
		if ns.Count(slot.SlotAssigned) > 0 || ns.Count(slot.SlotImporting) > 0 {
			return false
		}
	}
	return foundMaster
}

// SlotMigrationInProgress reports whether any slot migration (recorded in the
// CR status or observed live) is still pending, including extra shards that
// cannot yet be proven slotless. It is the single gate that separates "slots
// have been migrated away" from "the extra shards merely look empty".
func SlotMigrationInProgress(cluster types.ClusterInstance) bool {
	if cluster == nil {
		return false
	}
	// 1. the CR status records slots that are still importing/migrating
	if status := cluster.Status(); status != nil {
		for _, shard := range status.Shards {
			for _, s := range shard.Slots {
				if s.Status == slot.SlotMigrating.String() || s.Status == slot.SlotImporting.String() {
					return true
				}
			}
		}
	}
	// 2. the live masters report importing/migrating slots (target shard side
	//    included: a destination that is still importing has not finished)
	for _, shard := range cluster.Shards() {
		for _, node := range shard.Nodes() {
			if node.Role() != core.NodeRoleMaster || node.Slots() == nil {
				continue
			}
			if node.Slots().Count(slot.SlotMigrating) > 0 || node.Slots().Count(slot.SlotImporting) > 0 {
				return true
			}
		}
	}
	// 3. an extra shard that cannot be proven slotless may still hold slots
	desired := int(cluster.Definition().Spec.Replicas.Shards)
	for _, shard := range cluster.Shards() {
		if shard.Index() >= desired && !ShardSlotlessVerified(shard) {
			return true
		}
	}
	return false
}

// CanCleanupExtraShards reports whether the scale-down may delete the extra
// StatefulSets. Cleanup is allowed only when the cluster is connected, no slot
// migration is pending anywhere (including target shards that are still
// importing), and EVERY extra shard is proven slotless. Otherwise the engine
// must keep migrating (or wait), never clean resources.
func CanCleanupExtraShards(cluster types.ClusterInstance) bool {
	if cluster == nil || IsDisconnectedButIntact(cluster) {
		return false
	}
	desired := int(cluster.Definition().Spec.Replicas.Shards)
	extra := 0
	for _, shard := range cluster.Shards() {
		if shard.Index() < desired {
			continue
		}
		extra += 1
		if !ShardSlotlessVerified(shard) {
			return false
		}
	}
	if extra == 0 {
		return false
	}
	return !SlotMigrationInProgress(cluster)
}

// ScaleDownInProgress reports whether the cluster is scaling down AND the slot
// migration has not settled yet. Hot updates (password/config) must not preempt
// in that state: a config/ACL write while slots are moving races the migration
// and can leave the cluster half-updated.
func ScaleDownInProgress(cluster types.ClusterInstance) bool {
	if cluster == nil {
		return false
	}
	desired := int(cluster.Definition().Spec.Replicas.Shards)
	return len(cluster.Shards()) > desired && SlotMigrationInProgress(cluster)
}

// ScaleDownDecision is the action the engine should take on the scale-down path.
type ScaleDownDecision int

const (
	// ScaleDownNotScaling: the shard count matches the spec; not a scale-down.
	ScaleDownNotScaling ScaleDownDecision = iota
	// ScaleDownWait: the cluster is disconnected but its slots are intact. Wait
	// for reconnection; do not migrate or fail over.
	ScaleDownWait
	// ScaleDownMigrate: slots are still on the extra shards (or their state
	// cannot be verified). Keep/re-drive the migration; never clean.
	ScaleDownMigrate
	// ScaleDownCleanup: migration finished and every extra shard is proven
	// slotless. The extra resources may be deleted.
	ScaleDownCleanup
)

// DecideScaleDown classifies the scale-down path from the observed state. It is
// the single source of truth for the engine's scale-down branch so the ordering
// (disconnect > migration > cleanup) is testable in isolation.
func DecideScaleDown(cluster types.ClusterInstance) ScaleDownDecision {
	if cluster == nil {
		return ScaleDownNotScaling
	}
	desired := int(cluster.Definition().Spec.Replicas.Shards)
	if len(cluster.Shards()) <= desired {
		return ScaleDownNotScaling
	}
	if IsDisconnectedButIntact(cluster) {
		return ScaleDownWait
	}
	if CanCleanupExtraShards(cluster) {
		return ScaleDownCleanup
	}
	return ScaleDownMigrate
}

// ShouldPreserveMigratedLayout reports whether the shard count already matches
// the spec while some shard owns no slot and every slot is still owned
// elsewhere. That is what a cancelled scale-down looks like when slots had
// already moved off the extra shards: the migrated slots must stay where they
// are (and the empty shard must not be refilled by reassigning every slot).
func ShouldPreserveMigratedLayout(cluster types.ClusterInstance) bool {
	if cluster == nil {
		return false
	}
	// Only a *settled* migration qualifies. While a plan or a live flag is still
	// pending the engine must keep driving the migration, not freeze the layout —
	// otherwise a scale-up whose new shard has not received its slots yet would
	// be mistaken for a cancelled scale-down and never progress.
	if SlotMigrationInProgress(cluster) {
		return false
	}
	desired := int(cluster.Definition().Spec.Replicas.Shards)
	if desired != len(cluster.Shards()) {
		return false
	}
	// A scale-up creates new StatefulSets before the plan covers them: the
	// recorded status then has fewer shard entries than the live count, and the
	// empty shard is simply waiting for its first slots. That must fall through to
	// the allocation path, not be frozen as a "preserved" layout.
	if status := cluster.Status(); status != nil && len(status.Shards) < len(cluster.Shards()) {
		return false
	}
	shardWithoutSlot := false
	for _, shard := range cluster.Shards() {
		if ShardAssignedSlots(shard).Count(slot.SlotAssigned) == 0 {
			shardWithoutSlot = true
			break
		}
	}
	return shardWithoutSlot && AllSlotsOwned(cluster)
}
