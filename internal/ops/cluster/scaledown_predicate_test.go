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
	"testing"

	"github.com/chideat/valkey-operator/api/core"
	"github.com/chideat/valkey-operator/api/v1alpha1"
	"github.com/chideat/valkey-operator/pkg/slot"
	"github.com/chideat/valkey-operator/pkg/types"
	"k8s.io/utils/ptr"
)

func master(id string, slots *slot.Slots, joined bool) *simNode {
	return &simNode{id: id, role: core.NodeRoleMaster, joined: joined, slotMap: slots, state: map[bool]string{true: "ok", false: "fail"}[joined]}
}

func shardOf(index int, nodes ...types.ValkeyNode) types.ClusterShard {
	return &simShard{index: index, nodes: nodes}
}

func statusWith(index int32, status, slotsStr string, target int32) *v1alpha1.ClusterShards {
	return &v1alpha1.ClusterShards{Index: index, Slots: []*v1alpha1.ClusterShardsSlotStatus{{
		Status: status, Slots: slotsStr, ShardIndex: ptr.To(target),
	}}}
}

// A shard is proven slotless only when a known, joined master answers with an
// empty slot map. Any doubt (no id, terminating, unreachable, nil map) must
// return false — deleting a StatefulSet that still owns slots loses data.
func TestShardSlotlessVerified(t *testing.T) {
	assigned := mustSlots(t, "0-4095")
	tests := []struct {
		name  string
		shard types.ClusterShard
		want  bool
	}{
		{"joined master with empty map", shardOf(4, master("m", slot.NewSlots(), true)), true},
		{"joined master still owning slots", shardOf(4, master("m", assigned, true)), false},
		{"no master id", shardOf(4, master("", slot.NewSlots(), true)), false},
		{"terminating master", shardOf(4, func() types.ValkeyNode {
			n := master("m", slot.NewSlots(), true)
			n.terminate = true
			return n
		}()), false},
		{"disconnected master (cannot know)", shardOf(4, master("m", slot.NewSlots(), false)), false},
		{"nil slot map", shardOf(4, master("m", nil, true)), false},
		{"no master at all", shardOf(4, &simNode{id: "r", role: core.NodeRoleReplica}), false},
		{"nil shard", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ShardSlotlessVerified(tt.shard); got != tt.want {
				t.Errorf("ShardSlotlessVerified = %v, want %v", got, tt.want)
			}
		})
	}
}

// A target shard that is still importing has not finished, even though its
// recorded status is "importing" rather than "migrating".
func TestSlotMigrationInProgressSeesTargetImporting(t *testing.T) {
	c := &simCluster{
		desired: 2,
		shards: []types.ClusterShard{
			shardOf(0, master("a", mustSlots(t, "0-16383"), true)),
			shardOf(2, master("c", func() *slot.Slots {
				s := slot.NewSlots()
				_ = s.Set("0-1023", slot.SlotImporting)
				return s
			}(), true)),
		},
		status: nil,
	}
	if !SlotMigrationInProgress(c) {
		t.Fatal("target shard importing was not detected as in-flight migration")
	}

	// Same cluster with the importing settled and the target emptied: no migration.
	c.shards[1] = shardOf(2, master("c", slot.NewSlots(), true))
	if SlotMigrationInProgress(c) {
		t.Fatal("settled migration still reported as in progress")
	}
}

func TestSlotMigrationInProgressFromStatus(t *testing.T) {
	c := &simCluster{
		desired: 2,
		shards: []types.ClusterShard{
			shardOf(0, master("a", mustSlots(t, "0-16383"), true)),
			shardOf(1, master("b", slot.NewSlots(), true)),
		},
		status: []*v1alpha1.ClusterShards{
			statusWith(0, slot.SlotMigrating.String(), "0-1023", 1),
			statusWith(1, slot.SlotImporting.String(), "0-1023", 0),
		},
	}
	if !SlotMigrationInProgress(c) {
		t.Fatal("migrating entry recorded in status was not detected")
	}
}

// Cleanup requires: connected, migration settled, and every extra shard proven
// slotless.
func TestCanCleanupExtraShardsRequiresAll(t *testing.T) {
	mk := func(extraSlotMap *slot.Slots, connected bool) *simCluster {
		return &simCluster{
			desired: 2,
			shards: []types.ClusterShard{
				shardOf(0, master("a", mustSlots(t, "0-8191"), connected)),
				shardOf(1, master("b", mustSlots(t, "8192-16383"), connected)),
				shardOf(2, master("c", extraSlotMap, connected)),
			},
		}
	}
	tests := []struct {
		name string
		c    *simCluster
		want bool
	}{
		{"slotless extra, connected", mk(slot.NewSlots(), true), true},
		{"extra still holds slot", mk(mustSlots(t, "0-1023"), true), false},
		{"extra importing a slot", mk(func() *slot.Slots {
			s := slot.NewSlots()
			_ = s.Set("0-1023", slot.SlotImporting)
			return s
		}(), true), false},
		{"disconnected", mk(slot.NewSlots(), false), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanCleanupExtraShards(tt.c); got != tt.want {
				t.Errorf("CanCleanupExtraShards = %v, want %v", got, tt.want)
			}
		})
	}
}

// DecideScaleDown orders the three states: disconnect waits, unfinished
// migration keeps migrating, a clean slotless plan cleans up.
func TestDecideScaleDownOrdering(t *testing.T) {
	// Disconnected but intact: even with slotless extra shards, wait.
	disconnected := &simCluster{
		desired: 2,
		shards: []types.ClusterShard{
			shardOf(0, master("a", mustSlots(t, "0-8191"), false)),
			shardOf(1, master("b", mustSlots(t, "8192-16383"), false)),
			shardOf(2, master("c", slot.NewSlots(), false)),
		},
	}
	if got := DecideScaleDown(disconnected); got != ScaleDownWait {
		t.Fatalf("disconnected decision = %v, want ScaleDownWait", got)
	}

	// Not scaling down at all when shard count == spec.
	notScaling := &simCluster{desired: 3, shards: []types.ClusterShard{
		shardOf(0, master("a", mustSlots(t, "0-5461"), true)),
		shardOf(1, master("b", mustSlots(t, "5462-10922"), true)),
		shardOf(2, master("c", mustSlots(t, "10923-16383"), true)),
	}}
	if got := DecideScaleDown(notScaling); got != ScaleDownNotScaling {
		t.Fatalf("not-scaling decision = %v, want ScaleDownNotScaling", got)
	}
}
