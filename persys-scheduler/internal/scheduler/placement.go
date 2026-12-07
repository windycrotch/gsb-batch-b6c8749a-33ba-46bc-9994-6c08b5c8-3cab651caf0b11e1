package scheduler

import (
	"hash/fnv"
	"strings"
	"time"

	"github.com/persys-dev/persys-cloud/persys-scheduler/internal/models"
)

// Placement scoring weights. CPU and memory headroom dominate (a node
// that's actually short on resources should never outscore one that
// isn't), with a smaller spread term to avoid piling workloads onto an
// otherwise-tied node just because it happened to sort first. These are
// constants rather than a config knob for now because retuning them
// usefully needs operational data on real workload mixes that doesn't
// exist yet — a knob nobody has good values for is worse than no knob.
const (
	placementWeightCPU    = 0.4
	placementWeightMemory = 0.4
	placementWeightSpread = 0.2

	// pendingReservationTTL bounds how long an in-flight placement
	// reservation (see below) is counted against a node. Reservations are
	// now released as soon as the workload's real lifecycle says they are
	// no longer needed — confirmed Running, Failed, deleted, or relocated —
	// and whenever the owning node goes away or re-registers. The TTL is a
	// fallback, not the primary release path: it's the last line of defence
	// if that confirmation never arrives (lost heartbeat, agent wedged,
	// scheduler restarted mid-placement). It's chosen as a multiple of a
	// typical heartbeat interval so a reservation reliably outlives the
	// window where the node's own reported AvailableCPU/AvailableMemory
	// hasn't caught up yet, without leaking indefinitely when confirmation
	// is lost.
	pendingReservationTTL = 90 * time.Second
)

// pendingReservation tracks resources committed to a workload that was
// just assigned to a node but not yet reflected in that node's own
// heartbeat-reported availability.
type pendingReservation struct {
	cpu       float64
	memory    float64
	expiresAt time.Time
}

// reservationTotals is the sum of live reservations for one node.
type reservationTotals struct {
	cpu    float64
	memory float64
}

// reservationReleasesStatus reports whether a scheduler-visible workload
// status means the workload is no longer in the "just assigned, waiting
// for the node's heartbeat to catch up" window, so its in-flight
// reservation should be dropped. "Scheduled"/"Pending"/"RetryPending" and
// similar transitional states deliberately do NOT release: the work may
// still be materializing on the node, which is exactly what the
// reservation exists to cover.
func reservationReleasesStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "running", "failed", "completed", "stopped", "deleted":
		return true
	default:
		return false
	}
}

// reservePlacement records that workloadID has just been assigned to
// nodeID, committing the given CPU/memory.
//
// This exists because node.AvailableCPU/AvailableMemory are only updated
// by that node's own heartbeat, which lags behind an assignment decision.
// Without tracking commitments locally, concurrent placement decisions —
// routine now: reconciliation and monitoring run with bounded concurrency,
// and active-active mode can have multiple scheduler replicas placing
// workloads at the same time — can all read the same stale "available"
// numbers and independently pick the same node, oversubscribing it before
// any of their heartbeats catch up.
//
// A reservation is keyed both by node and by workload: at most one
// reservation exists per workload, and re-reserving a workload on a
// different node relocates it rather than double-counting. That single
// per-workload entry is what makes releasePlacement(workloadID) trivially
// correct regardless of which node the workload currently claims.
func (s *Scheduler) reservePlacement(nodeID, workloadID string, cpu float64, memory float64) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	s.reservePlacementLocked(nodeID, workloadID, cpu, memory, time.Now())
}

// reservePlacementLocked is reservePlacement without taking pendingMu.
// Callers that need to observe reservations and record a new one as a
// single atomic step (a placement decision) hold pendingMu themselves and
// call this directly, so no concurrent placement or cleanup can mutate
// the reservation set between the scoring snapshot and the claim.
func (s *Scheduler) reservePlacementLocked(nodeID, workloadID string, cpu float64, memory float64, now time.Time) {
	nodeID = strings.TrimSpace(nodeID)
	workloadID = strings.TrimSpace(workloadID)
	if nodeID == "" || workloadID == "" {
		return
	}
	if s.pendingReservations == nil {
		s.pendingReservations = make(map[string]map[string]pendingReservation)
	}
	if s.pendingWorkloadNode == nil {
		s.pendingWorkloadNode = make(map[string]string)
	}
	// At most one reservation per workload: moving a workload to a new
	// node drops whatever the old node still held for it.
	if prevNode, ok := s.pendingWorkloadNode[workloadID]; ok && prevNode != nodeID {
		if byWorkload := s.pendingReservations[prevNode]; byWorkload != nil {
			delete(byWorkload, workloadID)
			if len(byWorkload) == 0 {
				delete(s.pendingReservations, prevNode)
			}
		}
	}
	byWorkload, ok := s.pendingReservations[nodeID]
	if !ok {
		byWorkload = make(map[string]pendingReservation)
		s.pendingReservations[nodeID] = byWorkload
	}
	byWorkload[workloadID] = pendingReservation{
		cpu:       cpu,
		memory:    memory,
		expiresAt: now.Add(pendingReservationTTL),
	}
	s.pendingWorkloadNode[workloadID] = nodeID
}

// releasePlacement drops the in-flight reservation for workloadID, if it
// has one, regardless of which node it was recorded against. Called on
// every workload lifecycle transition that ends the "assigned but not yet
// confirmed by heartbeat" window: confirmed Running, Failed, Completed,
// Stopped, deleted, or relocated. It only touches scheduler memory — no
// etcd write, no node record mutation — so it is safe (and expected) to
// call even while the control plane is frozen.
func (s *Scheduler) releasePlacement(workloadID string) bool {
	workloadID = strings.TrimSpace(workloadID)
	if workloadID == "" {
		return false
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	nodeID, ok := s.pendingWorkloadNode[workloadID]
	if !ok {
		return false
	}
	delete(s.pendingWorkloadNode, workloadID)
	if byWorkload := s.pendingReservations[nodeID]; byWorkload != nil {
		delete(byWorkload, workloadID)
		if len(byWorkload) == 0 {
			delete(s.pendingReservations, nodeID)
		}
	}
	return true
}

// releasePlacementForWorkloadOnNode drops workloadID's reservation only if
// it is still recorded against nodeID. Used when a workload moves to a new
// node: the destination reservation is written separately, and the old
// node's stale commitment must not linger.
func (s *Scheduler) releasePlacementForWorkloadOnNode(nodeID, workloadID string) bool {
	nodeID = strings.TrimSpace(nodeID)
	workloadID = strings.TrimSpace(workloadID)
	if nodeID == "" || workloadID == "" {
		return false
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	byWorkload := s.pendingReservations[nodeID]
	if byWorkload == nil {
		return false
	}
	if _, ok := byWorkload[workloadID]; !ok {
		return false
	}
	delete(byWorkload, workloadID)
	if len(byWorkload) == 0 {
		delete(s.pendingReservations, nodeID)
	}
	if s.pendingWorkloadNode[workloadID] == nodeID {
		delete(s.pendingWorkloadNode, workloadID)
	}
	return true
}

// releasePlacementOnNode drops every reservation recorded against nodeID
// and returns how many were removed. Called when the node itself stops
// being a valid placement target — marked NotReady/unavailable, deleted, or
// re-registered after a reconnect — because reservations made against the
// previous incarnation of that node must never influence placement after
// it comes back. Like releasePlacement, this is memory-only and therefore
// unaffected by control-plane freeze.
func (s *Scheduler) releasePlacementOnNode(nodeID string) int {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return 0
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	return s.releasePlacementOnNodeLocked(nodeID)
}

// releasePlacementOnNodeLocked is releasePlacementOnNode without taking
// pendingMu. Callers that already hold the lock (e.g. a watch resync that
// sweeps many nodes in one pass) use this directly.
func (s *Scheduler) releasePlacementOnNodeLocked(nodeID string) int {
	byWorkload := s.pendingReservations[nodeID]
	if byWorkload == nil {
		return 0
	}
	released := 0
	for workloadID := range byWorkload {
		if s.pendingWorkloadNode[workloadID] == nodeID {
			delete(s.pendingWorkloadNode, workloadID)
		}
		delete(byWorkload, workloadID)
		released++
	}
	delete(s.pendingReservations, nodeID)
	return released
}

// pruneExpiredReservationsLocked removes reservations whose TTL elapsed.
// pendingMu must be held by the caller.
func (s *Scheduler) pruneExpiredReservationsLocked(now time.Time) {
	for nodeID, byWorkload := range s.pendingReservations {
		for workloadID, r := range byWorkload {
			if now.After(r.expiresAt) {
				delete(byWorkload, workloadID)
				if s.pendingWorkloadNode[workloadID] == nodeID {
					delete(s.pendingWorkloadNode, workloadID)
				}
			}
		}
		if len(byWorkload) == 0 {
			delete(s.pendingReservations, nodeID)
		}
	}
}

// reservationTotalsLocked returns a snapshot of live reservation totals
// per node after pruning expired entries. pendingMu must be held by the
// caller.
func (s *Scheduler) reservationTotalsLocked(now time.Time) map[string]reservationTotals {
	s.pruneExpiredReservationsLocked(now)
	totals := make(map[string]reservationTotals, len(s.pendingReservations))
	for nodeID, byWorkload := range s.pendingReservations {
		var t reservationTotals
		for _, r := range byWorkload {
			t.cpu += r.cpu
			t.memory += r.memory
		}
		totals[nodeID] = t
	}
	return totals
}

// pendingReservationSnapshot returns a consistent copy of live reservation
// totals per node. Every entry is either fully present or fully absent —
// callers never observe a node half-cleaned by a concurrent release.
func (s *Scheduler) pendingReservationSnapshot() map[string]reservationTotals {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	return s.reservationTotalsLocked(time.Now())
}

// pendingReservationFor sums non-expired reservations for nodeID, pruning
// expired entries as it goes so the map doesn't grow unboundedly.
func (s *Scheduler) pendingReservationFor(nodeID string) (cpu float64, memory float64) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	s.pruneExpiredReservationsLocked(time.Now())
	byWorkload, ok := s.pendingReservations[nodeID]
	if !ok {
		return 0, 0
	}
	for _, r := range byWorkload {
		cpu += r.cpu
		memory += r.memory
	}
	return cpu, memory
}

// reconcileReservationForWorkload releases a workload's in-flight
// reservation once its persisted state shows the workload no longer
// belongs in the "just assigned, heartbeat hasn't caught up" window.
// Hooked into every workload write (saveWorkload and updateWorkloadStatusCAS)
// so any lifecycle transition — agent-confirmed Running/Failed, delete,
// relocation, or a status pushed by drift remediation/monitoring — converges
// the reservation without each call site having to remember to do it.
//
// Deliberately memory-only: no etcd read/write, so it still runs (and is
// safe) while the control plane is frozen. A workload that is merely
// Scheduled/Pending/RetryPending keeps its reservation, which is correct —
// it has not yet been confirmed on the node.
func (s *Scheduler) reconcileReservationForWorkload(workload models.Workload) {
	if strings.TrimSpace(workload.ID) == "" {
		return
	}
	if reservationReleasesStatus(workload.Status) || strings.EqualFold(strings.TrimSpace(workload.DesiredState), "Deleted") {
		s.releasePlacement(workload.ID)
	}
}

// workloadCountsByNode returns how many non-terminal workloads are
// currently assigned to each node, plus the highest count on any single
// node, for use as the spread term in nodePlacementScore. Computed once
// per placement decision (not once per candidate node), so it costs one
// extra GetWorkloads() call per scheduling event — negligible next to
// actual scheduling event rates, unlike the per-workload agent RPCs the
// reconciler used to make on every cycle.
func (s *Scheduler) workloadCountsByNode() (counts map[string]int, maxCount int, err error) {
	workloads, err := s.GetWorkloads()
	if err != nil {
		return nil, 0, err
	}
	counts = make(map[string]int)
	for _, w := range workloads {
		if w.Status == "Completed" || w.Status == "Deleted" {
			continue
		}
		nodeID := strings.TrimSpace(w.NodeID)
		if nodeID == "" {
			continue
		}
		counts[nodeID]++
		if counts[nodeID] > maxCount {
			maxCount = counts[nodeID]
		}
	}
	return counts, maxCount, nil
}

// nodePlacementScore scores a feasible candidate node for a workload;
// higher is better. It blends three signals rather than the single
// CPU+memory average the previous version used:
//
//   - CPU and memory headroom, adjusted by the caller-supplied pending
//     reservation totals so resources already committed to workloads
//     assigned in this scheduling window (but not yet reflected in the
//     node's own heartbeat) count against the node instead of being
//     invisible. Callers pass totals captured from a single consistent
//     reservation snapshot, never a per-candidate live read.
//   - A spread term based on how many workloads are already assigned to
//     the node relative to the busiest candidate, so two nodes with
//     similar CPU/memory ratios aren't treated as identical if one is
//     already hosting far more workloads than the other.
//   - A small deterministic jitter, hashed from the workload and node ID
//     (not real randomness — reproducible for the same workload/node
//     pair), to break exact ties without always resolving them to
//     whichever node happens to sort first. Real ties are common in a
//     mostly-homogeneous fleet; always breaking them the same way is
//     itself a form of imbalance.
func nodePlacementScore(node models.Node, workload models.Workload, pendingCPU, pendingMemory float64, workloadCount, maxWorkloadCount int) float64 {
	cpuTotal := node.TotalCPU
	memTotal := float64(node.TotalMemory)
	if cpuTotal <= 0 || memTotal <= 0 {
		return -1e9
	}

	effectiveAvailableCPU := node.AvailableCPU - pendingCPU
	effectiveAvailableMemory := float64(node.AvailableMemory) - pendingMemory

	cpuHeadroom := effectiveAvailableCPU / cpuTotal
	memHeadroom := effectiveAvailableMemory / memTotal

	spreadTerm := 1.0
	if maxWorkloadCount > 0 {
		spreadTerm = 1.0 - (float64(workloadCount) / float64(maxWorkloadCount))
	}

	score := placementWeightCPU*cpuHeadroom + placementWeightMemory*memHeadroom + placementWeightSpread*spreadTerm
	score += placementTieBreakJitter(workload.ID, node.NodeID)
	return score
}

// placementTieBreakJitter returns a small, deterministic (not random)
// value in [0, 0.01) derived from the workload/node ID pair — large enough
// to reliably separate exact ties between the weighted terms above (which
// each range roughly 0-1), small enough to never override a genuine
// difference between two candidates.
func placementTieBreakJitter(workloadID, nodeID string) float64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(workloadID + "|" + nodeID))
	return (float64(h.Sum32()%1000) / 1000.0) * 0.01
}
