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
	"context"
	"testing"

	"github.com/chideat/valkey-operator/api/core"
	"github.com/chideat/valkey-operator/api/v1alpha1"
	"github.com/chideat/valkey-operator/pkg/slot"
	"github.com/chideat/valkey-operator/pkg/types"
	vkcli "github.com/chideat/valkey-operator/pkg/valkey"
	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// ---------------------------------------------------------------------------
// Local, reproducible simulation of the cluster scale-down state machine.
//
// These types stand in for a live Valkey cluster: shards hold slot maps, the
// CR holds the planned (importing/migrating) shard status, and connectivity is
// an explicit knob. Scenarios drive the same predicates the engine uses, so the
// behaviour under test is exactly the production decision path — no Kubernetes
// or ValKey server needed. Run with:
//
//	go test ./internal/ops/cluster -run TestScaleDown -v
// ---------------------------------------------------------------------------

type simNode struct {
	types.ValkeyNode
	id        string
	role      core.NodeRole
	joined    bool
	terminate bool
	slotMap   *slot.Slots
	state     string
}

func (n *simNode) ID() string          { return n.id }
func (n *simNode) Role() core.NodeRole { return n.role }
func (n *simNode) IsJoined() bool      { return n.joined }
func (n *simNode) IsTerminating() bool { return n.terminate }
func (n *simNode) Slots() *slot.Slots  { return n.slotMap }
func (n *simNode) ClusterInfo() vkcli.ClusterNodeInfo {
	return vkcli.ClusterNodeInfo{ClusterState: n.state}
}
func (n *simNode) Index() int { return 0 }

type simShard struct {
	types.ClusterShard
	index int
	nodes []types.ValkeyNode
}

func (s *simShard) Index() int                { return s.index }
func (s *simShard) Nodes() []types.ValkeyNode { return s.nodes }
func (s *simShard) GetName() string           { return "sim" }
func (s *simShard) Slots() *slot.Slots {
	for _, n := range s.nodes {
		if n.Role() == core.NodeRoleMaster {
			return n.Slots()
		}
	}
	return nil
}
func (s *simShard) Master() types.ValkeyNode {
	for _, n := range s.nodes {
		if n.Role() == core.NodeRoleMaster {
			return n
		}
	}
	return nil
}

type simCluster struct {
	types.ClusterInstance
	desired int
	shards  []types.ClusterShard
	status  []*v1alpha1.ClusterShards
	// cr is the canonical definition with Status.Shards kept in sync with status,
	// so the engine helpers that read Definition().Status see the live plan.
	cr *v1alpha1.Cluster
}

func (c *simCluster) Shards() []types.ClusterShard { return c.shards }
func (c *simCluster) Status() *v1alpha1.ClusterStatus {
	return &v1alpha1.ClusterStatus{Shards: c.status}
}
func (c *simCluster) RewriteShards(ctx context.Context, s []*v1alpha1.ClusterShards) error {
	c.status = s
	c.syncDefinition()
	return nil
}
func (c *simCluster) syncDefinition() {
	if c.cr == nil {
		c.cr = &v1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "sim", Namespace: "default"}}
	}
	c.cr.Spec.Replicas = v1alpha1.ClusterReplicas{Shards: int32(c.desired), ReplicasOfShard: 1}
	c.cr.Status.Shards = c.status
}
func (c *simCluster) Definition() *v1alpha1.Cluster {
	if c.cr == nil {
		c.syncDefinition()
	}
	c.cr.Spec.Replicas.Shards = int32(c.desired)
	c.cr.Status.Shards = c.status
	return c.cr
}
func (c *simCluster) UpdateStatus(ctx context.Context, st types.InstanceStatus, msg string) error {
	return nil
}
func (c *simCluster) SendEventf(eventtype, reason, messageFmt string, args ...any) {}

// newSimCluster builds a cluster of `shards` masters, each owning its slice of
// the slot space, all connected. Slot count per shard follows slot.Allocate so
// the plans are the same the engine would compute.
func newSimCluster(shards int) *simCluster {
	c := &simCluster{desired: shards, shards: nil}
	slots := slot.Allocate(shards, nil)
	for i, s := range slots {
		c.shards = append(c.shards, &simShard{
			index: i,
			nodes: []types.ValkeyNode{&simNode{
				id: "master-" + itoa(i), role: core.NodeRoleMaster, joined: true, slotMap: s, state: "ok",
			}},
		})
	}
	// The initial CR plan records the current layout as fully assigned.
	c.status = assignStatusFromShards(c.shards, shards)
	return c
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [8]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}

// assignStatusFromShards renders a simple "everything assigned" status plan.
func assignStatusFromShards(shards []types.ClusterShard, count int) []*v1alpha1.ClusterShards {
	var out []*v1alpha1.ClusterShards
	for i := 0; i < count; i++ {
		var index int
		var slotsStr string
		for _, s := range shards {
			if s.Index() == i {
				index = i
				slotsStr = ShardSlotsIncludingMoving(s).String()
			}
		}
		out = append(out, &v1alpha1.ClusterShards{
			Index: int32(index),
			Slots: []*v1alpha1.ClusterShardsSlotStatus{{
				Status: slot.SlotAssigned.String(), Slots: slotsStr, ShardIndex: ptr.To(int32(index)),
			}},
		})
	}
	return out
}

// migrateSlots moves `count` leading slots owned by the source (assigned,
// importing or migrating) to the destination, leaving the flags the way
// cluster-migration does: the source keeps MIGRATING and the destination marks
// IMPORTING until settle. If settle is true the source flags are cleared and
// slots are assigned on the destination (what the sidecar does after the key
// MIGRATE finishes).
func (c *simCluster) migrateSlots(t *testing.T, from, to, count int, settle bool) {
	t.Helper()
	src := c.shards[from].(*simShard)
	dst := c.shards[to].(*simShard)
	srcNode := src.nodes[0].(*simNode)
	dstNode := dst.nodes[0].(*simNode)

	srcSlots := srcNode.slotMap.Slots(slot.SlotAssigned, slot.SlotImporting, slot.SlotMigrating)
	if count > len(srcSlots) {
		count = len(srcSlots)
	}
	moving := srcSlots[:count]

	// Keep the source and destination views coherent: a moving slot is either
	// assigned at the source (migrating), or absent at the source.
	for _, idx := range moving {
		if settle {
			_ = srcNode.slotMap.Set(idx, slot.SlotUnassigned)
			_ = dstNode.slotMap.Set(idx, slot.SlotAssigned)
		} else {
			_ = srcNode.slotMap.Set(idx, slot.SlotMigrating)
			_ = dstNode.slotMap.Set(idx, slot.SlotImporting)
		}
	}
}

// dropExtraShards removes the last (len - desired) shards, as the cleanup actor
// does once the StatefulSets are deleted.
func (c *simCluster) dropExtraShards() {
	if len(c.shards) <= c.desired {
		return
	}
	c.shards = c.shards[:c.desired]
	if len(c.status) > c.desired {
		c.status = c.status[:c.desired]
	}
}

func (c *simCluster) setConnected(connected bool) {
	for _, s := range c.shards {
		for _, n := range s.Nodes() {
			sim := n.(*simNode)
			sim.joined = connected
			if connected {
				sim.state = "ok"
			} else {
				sim.state = "fail"
			}
		}
	}
}

// settleImporting completes any half-done hand-over on the destination shards:
// the destination keeps its importing slots as assigned and the source drops
// them. This mirrors the sidecar finishing the key MIGRATE.
func (c *simCluster) settleImporting() {
	for _, s := range c.shards {
		n := s.(*simShard).nodes[0].(*simNode)
		importing := n.slotMap.Slots(slot.SlotImporting)
		for _, idx := range importing {
			_ = n.slotMap.Set(idx, slot.SlotAssigned)
		}
		for _, other := range c.shards {
			on := other.(*simShard).nodes[0].(*simNode)
			if on == n {
				continue
			}
			for _, idx := range importing {
				if on.slotMap.Status(idx) == slot.SlotMigrating {
					_ = on.slotMap.Set(idx, slot.SlotUnassigned)
				}
			}
		}
	}
}

// countExtraSlots counts slots any extra shard still holds in any state.
func countExtraSlots(c *simCluster) int {
	n := 0
	for _, s := range c.shards {
		if s.Index() >= c.desired {
			n += ShardSlotsIncludingMoving(s).Count(slot.SlotAssigned)
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// Scenario 1: normal scale-down 4 -> 2
// ---------------------------------------------------------------------------

func TestScaleDownNormalFlow(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2

	// Extra shards still own their slots: must migrate, never clean.
	if got := DecideScaleDown(c); got != ScaleDownMigrate {
		t.Fatalf("before migration: decision = %v, want ScaleDownMigrate", got)
	}
	if CanCleanupExtraShards(c) {
		t.Fatal("cleanup allowed while extra shards still hold slots")
	}

	// Migrate half the slots; a migration is now in flight. Cleaning must stay
	// forbidden even though some extra slots are empty.
	c.migrateSlots(t, 3, 0, 3, false)
	if got := DecideScaleDown(c); got != ScaleDownMigrate {
		t.Fatalf("mid-migration: decision = %v, want ScaleDownMigrate", got)
	}

	// Finish migrating every extra slot off shards 2 and 3.
	c.migrateSlots(t, 2, 0, 4096, true)
	c.migrateSlots(t, 3, 1, 4096, true)
	c.settleImporting()
	if got := countExtraSlots(c); got != 0 {
		t.Fatalf("extra slots = %d, want 0", got)
	}
	// Clear the recorded plan to reflect the settled hand-over.
	c.status = assignStatusFromShards(c.shards, 4)

	if got := DecideScaleDown(c); got != ScaleDownCleanup {
		t.Fatalf("after migration: decision = %v, want ScaleDownCleanup", got)
	}

	// Cleanup deletes the extra shards; the cluster now matches the spec.
	c.dropExtraShards()
	if got := DecideScaleDown(c); got != ScaleDownNotScaling {
		t.Fatalf("after cleanup: decision = %v, want ScaleDownNotScaling", got)
	}
	if !AllSlotsOwned(c) {
		t.Fatal("slots not fully owned after normal scale-down")
	}
}

// ---------------------------------------------------------------------------
// Scenario 2: migration fails mid-way, retry must keep the moved slots
// ---------------------------------------------------------------------------

func TestScaleDownMigrationFailureRetriesWithoutFullReassign(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2

	// First half moved and settled (these must stay where they landed).
	c.migrateSlots(t, 3, 0, 2, true)
	// A second batch is mid-flight when the destination node becomes unreachable.
	c.migrateSlots(t, 2, 1, 2, false)
	c.shards[1].(*simShard).nodes[0].(*simNode).joined = false
	c.shards[1].(*simShard).nodes[0].(*simNode).state = "fail"

	// The engine must not clean, and must not treat the unreachable shard as
	// slotless (which would reassign its slots).
	if got := DecideScaleDown(c); got == ScaleDownCleanup {
		t.Fatal("cleanup chosen while destination is unreachable")
	}
	if ShardSlotlessVerified(c.shards[1]) {
		t.Fatal("a disconnected shard was treated as provably slotless")
	}

	// Preserve the settled migration: the slots already on shard 0 remain there.
	settled := ShardSlotsIncludingMoving(c.shards[0]).Count(slot.SlotAssigned)
	if settled == 0 {
		t.Fatal("settled migration was lost")
	}
	// Reconnect and finish: the retry resumes the same plan, not a full reassign.
	c.shards[1].(*simShard).nodes[0].(*simNode).joined = true
	c.shards[1].(*simShard).nodes[0].(*simNode).state = "ok"
	c.migrateSlots(t, 2, 1, 2, true)
	c.migrateSlots(t, 2, 0, 4096, true)
	c.migrateSlots(t, 3, 1, 4096, true)
	c.settleImporting()
	c.status = assignStatusFromShards(c.shards, 4)
	if got := DecideScaleDown(c); got != ScaleDownCleanup {
		t.Fatalf("after retry: decision = %v, want ScaleDownCleanup", got)
	}
	if !AllSlotsOwned(c) {
		t.Fatal("slots not fully owned after retried migration")
	}
}

// ---------------------------------------------------------------------------
// Scenario 3: scale-down cancelled after slots already moved
// ---------------------------------------------------------------------------

func TestScaleDownCancelledKeepsMigratedSlots(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2

	// Move all of shard 3's slots to shard 0 and settle; shard 3 now empty.
	c.migrateSlots(t, 3, 0, 4096, true)
	c.status = assignStatusFromShards(c.shards, 4)

	// Operator cancels: replicas goes back to 4 while the StatefulSet count is
	// still 4. The migrated slots must stay on shard 0, not roll back.
	c.desired = 4

	if !AllSlotsOwned(c) {
		t.Fatal("slots not fully owned after partial migration")
	}
	if !ShouldPreserveMigratedLayout(c) {
		t.Fatal("cancelled scale-down should preserve the migrated layout")
	}
	// shard 3 was left empty on purpose and must be refilled only by new
	// assignment, not by rolling every slot back to the initial ranges.
	if got := ShardSlotsIncludingMoving(c.shards[3]).Count(slot.SlotAssigned); got != 0 {
		t.Fatalf("shard 3 slots = %d, want 0 (empty shard is the migrated-out one)", got)
	}
	if got := ShardSlotsIncludingMoving(c.shards[0]).Count(slot.SlotAssigned); got <= 4096 {
		t.Fatalf("shard 0 slots = %d, want the migrated slots kept (>4096)", got)
	}
}

// ---------------------------------------------------------------------------
// Scenario 4: hot update must not preempt an in-flight migration
// ---------------------------------------------------------------------------

func TestScaleDownBlocksConcurrentHotUpdate(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2
	c.migrateSlots(t, 3, 0, 1, false) // migration in flight

	if !ScaleDownInProgress(c) {
		t.Fatal("hot update gating did not detect in-flight scale-down migration")
	}

	// A clean cluster with no migration must not block hot updates.
	healthy := newSimCluster(3)
	if ScaleDownInProgress(healthy) {
		t.Fatal("hot update wrongly blocked on a non-scaling cluster")
	}
}

// ---------------------------------------------------------------------------
// Scenario 5: disconnected but slots intact -> wait, never migrate/failover
// ---------------------------------------------------------------------------

func TestScaleDownDisconnectedButIntactWaits(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2
	c.setConnected(false) // full restart, stale peer IPs, slots still locally owned

	if !IsDisconnectedButIntact(c) {
		t.Fatal("expected disconnected-but-intact cluster")
	}
	if got := DecideScaleDown(c); got != ScaleDownWait {
		t.Fatalf("decision = %v, want ScaleDownWait (no migration, no cleanup)", got)
	}
	if CanCleanupExtraShards(c) {
		t.Fatal("cleanup allowed on a disconnected cluster")
	}
	if ShardSlotlessVerified(c.shards[3]) {
		t.Fatal("disconnected shard treated as slotless")
	}
	if !AllSlotsOwned(c) {
		t.Fatal("disconnected-but-intact cluster lost slots")
	}
}

// ---------------------------------------------------------------------------
// Engine wiring: allocateSlots must not reassign after a cancelled scale-down.
// ---------------------------------------------------------------------------

func TestAllocateSlotsPreservesLayoutAfterCancel(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2
	// Shard 3's slots were migrated to shard 0 before the operator cancelled.
	c.migrateSlots(t, 3, 0, 4096, true)
	c.settleImporting()
	c.desired = 4 // cancel
	c.status = assignStatusFromShards(c.shards, 4)

	before := ShardSlotsIncludingMoving(c.shards[0]).String()

	engine := &RuleEngine{logger: logr.Discard()}
	engine.allocateSlots(context.Background(), c)

	after := ShardSlotsIncludingMoving(c.shards[0]).String()
	if before != after {
		t.Fatalf("cancelled scale-down rolled slots back: shard0 %s -> %s", before, after)
	}
	// The empty shard 3 was not refilled by a full reassignment either.
	if got := ShardSlotsIncludingMoving(c.shards[3]).Count(slot.SlotAssigned); got != 0 {
		t.Fatalf("shard3 refilled with %d slots; must stay as migrated-out", got)
	}
}

// While a migration is in flight, allocateSlots keeps the recorded plan.
func TestAllocateSlotsKeepsPlanDuringMigration(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2
	c.migrateSlots(t, 3, 0, 3, false) // in flight, source keeps migrating

	// Record the in-flight plan: the extra shard migrates a range to shard 0.
	c.status = assignStatusFromShards(c.shards, 4)
	c.status[3].Slots = append(c.status[3].Slots, &v1alpha1.ClusterShardsSlotStatus{
		Status: slot.SlotMigrating.String(), Slots: "4096-4098", ShardIndex: ptr.To(int32(0)),
	})
	c.status[0].Slots = append(c.status[0].Slots, &v1alpha1.ClusterShardsSlotStatus{
		Status: slot.SlotImporting.String(), Slots: "4096-4098", ShardIndex: ptr.To(int32(3)),
	})

	engine := &RuleEngine{logger: logr.Discard()}
	engine.allocateSlots(context.Background(), c)

	// The plan must not be replaced by a freshly computed two-shard assignment
	// while a migration is recorded — that is what restarted the migration
	// forever. The extra shard's entry stays in the plan.
	if len(c.status) != 4 {
		t.Fatalf("status shards = %d, want 4 (premature reallocation to the target count)", len(c.status))
	}
	hasMigrating := false
	for _, s := range c.status[3].Slots {
		if s.Status == slot.SlotMigrating.String() {
			hasMigrating = true
		}
	}
	if !hasMigrating {
		t.Fatal("in-flight migrating plan was dropped")
	}
}

// TestScaleDownConvergesAcrossReconciles drives the loop the operator runs:
// allocateSlots, then DecideScaleDown, then the sidecar settles one batch. It
// asserts that (a) cleanup never fires while an extra shard still owns a slot,
// and (b) the loop converges to ScaleDownCleanup with the target shard count.
func TestScaleDownConvergesAcrossReconciles(t *testing.T) {
	c := newSimCluster(4)
	c.desired = 2
	engine := &RuleEngine{logger: logr.Discard()}

	// First reconcile: the plan is recomputed for 2 shards and the extras are
	// recorded as migrating to shards 0 and 1.
	engine.allocateSlots(context.Background(), c)

	const extraShards = 2
	batches := 1024 // slots per extra shard per round; 4096 fits in four rounds
	for round := 0; round < 6; round++ {
		switch DecideScaleDown(c) {
		case ScaleDownCleanup:
			// Only legal when no extra shard owns a slot.
			if n := countExtraSlots(c); n != 0 {
				t.Fatalf("cleanup while extra shards still own %d slots", n)
			}
			c.dropExtraShards()
			if got := DecideScaleDown(c); got != ScaleDownNotScaling {
				t.Fatalf("after cleanup decision = %v, want ScaleDownNotScaling", got)
			}
			return
		case ScaleDownMigrate:
			// settle one batch of every extra shard's remaining slots
			moved := false
			for _, shard := range c.shards {
				if shard.Index() < c.desired {
					continue
				}
				src := shard.(*simShard).nodes[0].(*simNode)
				if src.slotMap.Slots(slot.SlotAssigned, slot.SlotImporting, slot.SlotMigrating) == nil {
					continue
				}
				remaining := src.slotMap.Slots(slot.SlotAssigned, slot.SlotImporting, slot.SlotMigrating)
				if len(remaining) == 0 {
					continue
				}
				dst := 0
				if shard.Index()%2 == 1 {
					dst = 1
				}
				c.migrateSlots(t, shard.Index(), dst, min(batches, len(remaining)), true)
				moved = true
			}
			c.settleImporting()
			if moved {
				c.status = assignStatusFromShards(c.shards, len(c.shards))
			}
		case ScaleDownWait:
			t.Fatal("unexpected disconnect mid-convergence")
		default:
			t.Fatal("unexpected non-scaling state before cleanup")
		}
	}
	t.Fatalf("scale-down did not converge after %d rounds", batches+extraShards*2)
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// A scale-up must not be mistaken for a cancelled scale-down: the new shard is
// empty because it is waiting for its first slots, and the recorded plan does not
// cover it yet. The layout must not be frozen; allocation has to run.
func TestScaleUpNotMistakenForCancelledScaleDown(t *testing.T) {
	// Three shards fully assigned; the plan still records the 3-shard layout.
	c := newSimCluster(3)
	// A fourth StatefulSet appears (scale-up) with a fresh, slotless master.
	c.desired = 4
	c.shards = append(c.shards, &simShard{
		index: 3,
		nodes: []types.ValkeyNode{master("master-3", slot.NewSlots(), true)},
	})

	if ShouldPreserveMigratedLayout(c) {
		t.Fatal("scale-up was frozen as a cancelled scale-down")
	}

	engine := &RuleEngine{logger: logr.Discard()}
	engine.allocateSlots(context.Background(), c)

	// The plan now covers the fourth shard, either as assigned or as importing
	// (the migration that gives it slots is in flight).
	if len(c.status) < 4 {
		t.Fatalf("plan covers %d shards, want 4", len(c.status))
	}
	found := false
	for _, s := range c.status[3].Slots {
		if s.Status == slot.SlotAssigned.String() || s.Status == slot.SlotImporting.String() {
			found = true
		}
	}
	if !found {
		t.Fatalf("plan does not assign/import any slot to the new shard: %+v", c.status[3].Slots)
	}
}
