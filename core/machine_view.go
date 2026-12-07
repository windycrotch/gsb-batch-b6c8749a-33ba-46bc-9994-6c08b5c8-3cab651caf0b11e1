// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package core

import (
	"slices"
	"time"
)

// maxBoundAhead bounds how far after W a member's JoinAt or LeaveAt may lie and still be a boundary
// reading: 2^62 ns, about 146 years (MCH-350).
const maxBoundAhead = time.Duration(1) << 62

// viewState is the applied view and what recomputing the assignments needs from it.
type viewState struct {
	// view is the applied view. Status reports its version.
	view View

	// applied reports that a view has been applied.
	applied bool

	// wall is W: the view's wall-clock time, without a monotonic reading.
	wall time.Time

	// appliedAt is A: the machine's reading when the view was applied.
	appliedAt time.Duration

	// dirty reports that the assignments no longer match the applied view. With the boundary
	// readings, it is the only thing that makes a step recompute, so a plain tick between them never
	// does.
	dirty bool

	// bounds holds the boundary readings of the applied view, ascending and distinct (MCH-350): A +
	// b.Sub(W) for every non-zero JoinAt and LeaveAt b of its members with 0 < b.Sub(W) < 2^62 ns, in a
	// view without slots. A reading the clock cannot reach, past maxReading, is left out. Eligibility
	// changes only at a member's bounds, so a recompute at each of these readings keeps the assignment
	// what the view gives at the clock's wall-clock time, unless a bound 2^62 ns or more after W passes.
	bounds []time.Duration

	// next is the index in bounds of the first reading after the latest recompute. Every step
	// recomputes when that reading is at or before the clock (MCH-320), so after phase C every reading
	// from next on is after the clock.
	next int
}

// applyViewInput applies a view that arrives as in. Other inputs have no effect here.
func (m *Machine) applyViewInput(in Input) {
	if v, ok := in.(ViewChanged); ok {
		m.applyView(v)
	}
}

// applyView applies the view of in unless its version is older than the applied one or it is not
// valid. A view of the same version applies: the driver may correct a snapshot without renumbering
// it.
func (m *Machine) applyView(in ViewChanged) {
	if in.View.Version < m.status.ViewVersion || in.View.Validate() != nil {
		return
	}
	m.status.ViewVersion = in.View.Version
	wall := in.Wall.Round(0)
	bounds := appendBounds(m.view.bounds[:0], in.View, wall, m.status.Now)
	m.view = viewState{view: in.View, applied: true, wall: wall, appliedAt: m.status.Now, dirty: true, bounds: bounds}
	m.trackVacancy()
	m.applyViewSlots()
}

// appendBounds appends to dst the boundary readings of v, applied at the reading appliedAt with the
// wall-clock time wall, and returns dst sorted with repeats removed (MCH-350). A view with slots has
// none: its placement keys are its slots, whatever the members' bounds. Only Sub on the inputs' times
// and Duration arithmetic form a reading; d <= maxReading-appliedAt keeps appliedAt+d from overflowing,
// and leaves out a reading the clock never reaches.
func appendBounds(dst []time.Duration, v View, wall time.Time, appliedAt time.Duration) []time.Duration {
	if v.Slots != 0 {
		return dst
	}
	for i := range v.Members {
		for _, b := range [...]time.Time{v.Members[i].JoinAt, v.Members[i].LeaveAt} {
			if b.IsZero() {
				continue
			}
			if d := b.Sub(wall); d > 0 && d < maxBoundAhead && d <= maxReading-appliedAt {
				dst = append(dst, appliedAt+d)
			}
		}
	}
	slices.Sort(dst)
	return slices.Compact(dst)
}

// boundPassed reports whether a boundary reading lies after the latest recompute and at or before now
// (MCH-320's boundary trigger).
func (v *viewState) boundPassed(now time.Duration) bool {
	return v.next < len(v.bounds) && v.bounds[v.next] <= now
}

// nextBound returns the first boundary reading after the latest recompute, and whether there is one.
func (v *viewState) nextBound() (time.Duration, bool) {
	if v.next < len(v.bounds) {
		return v.bounds[v.next], true
	}
	return 0, false
}

// recomputeAssignments is phase C: it stores a new assignment for every space, and the Wanted flag
// of every shard, when the applied view, the held slot or a slot's expiry mark has changed since the last
// time, or a boundary reading of the applied view has passed since then (MCH-320). A vacant slot marked
// expired is no placement key. The assignment follows the view while the member drains, but nothing is
// wanted then.
func (m *Machine) recomputeAssignments() {
	if !m.view.dirty && !m.view.boundPassed(m.status.Now) {
		return
	}
	m.view.dirty = false
	for m.view.boundPassed(m.status.Now) {
		m.view.next++
	}

	keys, _ := PlacementKeys(m.view.view, m.view.wall.Add(m.status.Now-m.view.appliedAt), m.expiredSlots())

	own := m.placementKey()
	for i, s := range m.cfg.Spaces {
		assignment := make([]string, s.Shards)
		shards := m.status.Spaces[i].Shards
		for shard, k := range Balanced(s.Name, s.Shards, keys) {
			if k >= 0 {
				assignment[shard] = keys[k]
			}
			shards[shard].Wanted = !m.status.Draining && own != "" && assignment[shard] == own
		}
		m.assignments[i] = assignment
	}
}

// armBoundTimer arms the first boundary reading after the clock, while the session is neither lost nor
// closed (MCH-800 item 12). Phase C has passed every reading at or before the clock.
func (m *Machine) armBoundTimer(w *wakeTimer) {
	if m.sessionLost() || m.status.Session == SessionStateClosed {
		return
	}
	if at, ok := m.view.nextBound(); ok {
		w.arm(at)
	}
}

// placementKey returns the key under which the applied view gives this member shards, or "" when
// it gives the member none (MCH-330). With slots that is the key of the held slot, so a standby, or a
// member whose slot is retired, wants nothing. Without slots it is the member's ID, unless the member
// still holds a slot: a group that has dropped its slots retires that slot, and the member wants nothing
// until it has released it.
func (m *Machine) placementKey() string {
	if m.view.view.Slots > 0 {
		return m.slotKey()
	}
	if m.status.Slot >= 0 {
		return ""
	}
	return m.cfg.Member
}
