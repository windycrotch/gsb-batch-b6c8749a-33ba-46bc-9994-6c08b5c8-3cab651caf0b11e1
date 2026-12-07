package scheduler

import (
	"sync"
	"testing"
	"time"

	"github.com/persys-dev/persys-cloud/persys-scheduler/internal/models"
)

func newTestScheduler() *Scheduler {
	return &Scheduler{
		mode:                ModeNormal,
		pendingReservations: map[string]map[string]pendingReservation{},
		pendingWorkloadNode: map[string]string{},
	}
}

func testNode(id string, cpu float64) models.Node {
	return models.Node{
		NodeID:          id,
		Status:          "Ready",
		TotalCPU:        cpu,
		AvailableCPU:    cpu,
		TotalMemory:     8192,
		AvailableMemory: 8192,
	}
}

func testWorkload(id string, cpu float64) models.Workload {
	return models.Workload{ID: id, Resources: models.Resources{CPUUsage: cpu}}
}

func TestReservationReleasedOnConfirmedRunning(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)
	// Still in flight: a bare Scheduled status must keep the reservation.
	s.reconcileReservationForWorkload(models.Workload{ID: "wl-1", Status: "Scheduled"})
	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 1.0 || mem != 1024 {
		t.Fatalf("reservation should persist while workload is only Scheduled, got cpu=%v mem=%v", cpu, mem)
	}

	s.reconcileReservationForWorkload(models.Workload{ID: "wl-1", Status: "Running"})
	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 0 || mem != 0 {
		t.Fatalf("reservation should be released once workload is Running, got cpu=%v mem=%v", cpu, mem)
	}
}

func TestReservationReleasedOnFailed(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 2.0, 2048)
	s.reconcileReservationForWorkload(models.Workload{ID: "wl-1", Status: "Failed", StatusInfo: models.WorkloadStatusInfo{ActualState: "Failed"}})
	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 0 || mem != 0 {
		t.Fatalf("reservation should be released after failure, got cpu=%v mem=%v", cpu, mem)
	}
}

func TestReservationReleasedOnDesiredDeleted(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 1.0, 512)
	s.reconcileReservationForWorkload(models.Workload{ID: "wl-1", Status: "Deleting", DesiredState: "Deleted"})
	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 0 || mem != 0 {
		t.Fatalf("reservation should be released when desired state is Deleted, got cpu=%v mem=%v", cpu, mem)
	}
}

func TestReleasePlacementIsIdempotentAndScoped(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)
	s.reservePlacement("node-a", "wl-2", 1.0, 1024)
	if !s.releasePlacement("wl-1") {
		t.Fatal("expected wl-1 reservation to be released")
	}
	if s.releasePlacement("wl-1") {
		t.Fatal("second release of the same workload should report nothing removed")
	}
	if cpu, _ := s.pendingReservationFor("node-a"); cpu != 1.0 {
		t.Fatalf("releasing wl-1 must not affect wl-2's reservation, got cpu=%v", cpu)
	}
	// Unknown workloads release nothing.
	if s.releasePlacement("missing") {
		t.Fatal("releasing an unknown workload should be a no-op")
	}
}

func TestRelocationMovesReservationNotDoubleCounts(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)
	// Re-assign the same workload to a new node: the old node's commitment
	// must disappear and the new node's must appear, never both.
	s.releasePlacementForWorkloadOnNode("node-a", "wl-1")
	s.releasePlacementForWorkloadOnNode("node-b", "wl-1") // no-op on the destination
	s.reservePlacement("node-b", "wl-1", 1.0, 1024)

	if cpu, _ := s.pendingReservationFor("node-a"); cpu != 0 {
		t.Fatalf("old node should no longer carry the workload, got cpu=%v", cpu)
	}
	if cpu, _ := s.pendingReservationFor("node-b"); cpu != 1.0 {
		t.Fatalf("new node should carry the workload, got cpu=%v", cpu)
	}

	// reservePlacement itself relocates (never duplicates) a workload.
	s.reservePlacement("node-c", "wl-1", 1.0, 1024)
	if cpu, _ := s.pendingReservationFor("node-b"); cpu != 0 {
		t.Fatalf("re-reserving on node-c should clear node-b, got cpu=%v", cpu)
	}
	if cpu, _ := s.pendingReservationFor("node-c"); cpu != 1.0 {
		t.Fatalf("node-c should hold the workload, got cpu=%v", cpu)
	}
}

func TestReleasePlacementOnNodeClearsAllItsReservations(t *testing.T) {
	s := newTestScheduler()
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)
	s.reservePlacement("node-a", "wl-2", 0.5, 512)
	s.reservePlacement("node-b", "wl-3", 1.0, 1024)

	if released := s.releasePlacementOnNode("node-a"); released != 2 {
		t.Fatalf("expected 2 reservations cleared for node-a, got %d", released)
	}
	if cpu, _ := s.pendingReservationFor("node-a"); cpu != 0 {
		t.Fatalf("node-a should be fully cleared, got cpu=%v", cpu)
	}
	if cpu, _ := s.pendingReservationFor("node-b"); cpu != 1.0 {
		t.Fatalf("node-b must be untouched, got cpu=%v", cpu)
	}
	// A workload whose node was cleared has no lingering reverse index entry:
	// releasing it later is a no-op, and re-reserving on a fresh node works.
	if s.releasePlacement("wl-1") {
		t.Fatal("wl-1 should already have been forgotten")
	}
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)
	if cpu, _ := s.pendingReservationFor("node-a"); cpu != 1.0 {
		t.Fatalf("node-a should accept fresh reservations after re-registration, got cpu=%v", cpu)
	}
}

func TestReservationTTLIsFallbackRelease(t *testing.T) {
	s := newTestScheduler()
	s.pendingMu.Lock()
	// Record a reservation that is already past its TTL.
	s.reservePlacementLocked("node-a", "wl-1", 1.0, 1024, time.Now().Add(-2*pendingReservationTTL))
	s.pendingMu.Unlock()

	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 0 || mem != 0 {
		t.Fatalf("expired reservation should be pruned, got cpu=%v mem=%v", cpu, mem)
	}
	if snap := s.pendingReservationSnapshot(); len(snap) != 0 {
		t.Fatalf("expired reservation should not appear in snapshot, got %+v", snap)
	}
}

func TestClaimBestCandidateAvoidsReservedNode(t *testing.T) {
	s := newTestScheduler()
	nodes := []models.Node{testNode("node-a", 4), testNode("node-b", 4)}
	// node-a already carries a big commitment from an earlier placement
	// decision that the node's heartbeat hasn't reflected yet.
	s.reservePlacement("node-a", "wl-existing", 3.0, 4096)

	winner, _ := s.claimBestCandidate(testWorkload("wl-new", 1.0), nodes, map[string]int{}, 0)
	if winner.NodeID != "node-b" {
		t.Fatalf("expected placement to avoid the heavily reserved node-a, got %q", winner.NodeID)
	}
	// The claim itself must now be visible to the next decision.
	if cpu, _ := s.pendingReservationFor("node-b"); cpu != 1.0 {
		t.Fatalf("claim should reserve the winner, got cpu=%v", cpu)
	}
}

func TestConcurrentPlacementDoesNotDoubleClaimSameNode(t *testing.T) {
	s := newTestScheduler()
	// Two identical, empty nodes: without reservation-aware claiming, both
	// concurrent decisions would read the same stale availability and pick the
	// same "least loaded" node.
	var wg sync.WaitGroup
	results := make([]string, 2)
	for i := 0; i < 2; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			nodes := []models.Node{testNode("node-a", 4), testNode("node-b", 4)}
			winner, _ := s.claimBestCandidate(testWorkload("wl-"+string(rune('1'+i)), 1.0), nodes, map[string]int{}, 0)
			results[i] = winner.NodeID
		}()
	}
	wg.Wait()

	if results[0] == results[1] {
		t.Fatalf("concurrent placements should not both select %q; got %v", results[0], results)
	}
}

func TestSnapshotNeverObservesHalfCleanedNode(t *testing.T) {
	s := newTestScheduler()
	populateBoth := func() {
		// Populating a node's commitments atomically (one critical section),
		// mirroring how a placement decision claims a slot while holding the
		// lock. Individual reservePlacement calls are deliberately NOT
		// grouped into an atomic unit by the scheduler itself, so the test
		// must not create a legitimately-partial state and then call it torn.
		s.pendingMu.Lock()
		s.reservePlacementLocked("node-a", "wl-1", 0.5, 256, time.Now())
		s.reservePlacementLocked("node-a", "wl-2", 0.5, 256, time.Now())
		s.pendingMu.Unlock()
	}
	populateBoth()

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			// A node lifecycle cleanup (mark NotReady / delete / re-register)
			// removes every reservation for the node in ONE locked step ...
			s.releasePlacementOnNode("node-a")
			// ... and the test then repopulates both, also atomically.
			populateBoth()
		}
		close(done)
	}()

	for {
		select {
		case <-done:
			wg.Wait()
			return
		default:
		}
		total := s.pendingReservationSnapshot()["node-a"]
		// Only "both present" (1.0/512) or "both absent" (0/0) are legal,
		// and they must vary together: a snapshot must never expose a node
		// with exactly one of its two reservations freed by a cleanup that
		// is still in progress.
		if (total.cpu == 0) != (total.memory == 0) {
			t.Fatalf("observed torn reservation snapshot cpu=%v mem=%v", total.cpu, total.memory)
		}
		if total.cpu != 0 && total.cpu != 1.0 {
			t.Fatalf("observed torn reservation snapshot cpu=%v mem=%v", total.cpu, total.memory)
		}
	}
}

func TestReservationConvergesWhileFrozenWithoutPersistence(t *testing.T) {
	s := newTestScheduler()
	// Freeze the control plane: no persistent writes are allowed.
	s.mode = ModeDegraded
	s.reservePlacement("node-a", "wl-1", 1.0, 1024)

	// Memory-only lifecycle convergence must still work while frozen.
	s.reconcileReservationForWorkload(models.Workload{ID: "wl-1", Status: "Running"})
	if cpu, mem := s.pendingReservationFor("node-a"); cpu != 0 || mem != 0 {
		t.Fatalf("reservation should converge in memory while frozen, got cpu=%v mem=%v", cpu, mem)
	}
	s.reservePlacement("node-a", "wl-2", 1.0, 1024)
	if cleared := s.releasePlacementOnNode("node-a"); cleared != 1 {
		t.Fatalf("node cleanup should clear reservations while frozen, got %d", cleared)
	}
	// The scheduler must still refuse persistent writes while frozen.
	if err := s.requireWritable(); err == nil {
		t.Fatal("persistent writes must remain blocked while frozen")
	}
}
