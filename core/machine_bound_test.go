// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package core_test

import (
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
	mc "github.com/hmdsefi/tenure/internal/machinecases"
)

// This file holds the tests of the boundary readings: a member's JoinAt or LeaveAt, as a reading of
// the machine, where it recomputes the assignment and which it wakes for (MCH-350, MCH-320's boundary
// trigger, MCH-800 item 12).

// inputStep is a step of the input in with the given result.
func inputStep(in core.Input, want ...core.Action) mc.Step {
	return mc.Step{Input: in, Want: want}
}

// TestATMCH52ScheduledJoinAndLeave runs a scheduled join and leave of member m2 on a space of two
// shards: m2 joins at the reading @4.5, which takes shard 1 from m1, and leaves at @8.5, which gives it
// back. The view's wall clock runs 0.5 s ahead of the readings, so m2's JoinAt and LeaveAt, at the wall
// times of @5 and @9 by mc.Wall, are the readings @4.5 and @8.5 by A + b.Sub(W), and no Wake names @5
// or @9.
func TestATMCH52ScheduledJoinAndLeave(t *testing.T) {
	view := core.View{Version: 1, Members: []core.Member{
		{ID: "m1", Slot: -1},
		{ID: "m2", Slot: -1, JoinAt: mc.Wall(mc.Ms(5000)), LeaveAt: mc.Wall(mc.Ms(9000))},
	}}
	s1 := func(state core.ShardState, since int64, term core.Term, reason core.StopReason, wanted bool) core.ShardStatus {
		return core.ShardStatus{State: state, Since: mc.Ms(since), Term: term, Reason: reason, Holder: "h1", Wanted: wanted}
	}
	c := scenarioIn(mc.C(mc.S("s", 2)),
		keepAlive(0, 2000),
		renewed(100, 0, extended(10000), wakeAt(2000)),
		inputStep(core.ViewChanged{Now: mc.Ms(300), View: view, Wall: mc.Wall(mc.Ms(800))},
			acquireS0(), core.Acquire{Space: "s", Shard: 1}, wakeAt(2000)),
		acquired(400, 7, startedS0(7, 10000), wakeAt(2000)),
		inputStep(core.Acquired{Now: mc.Ms(400), Space: "s", Shard: 1, Term: 8},
			core.StartRun{Space: "s", Shard: 1, Term: 8, Deadline: mc.Ms(10000)}, wakeAt(2000)),
		keepAlive(2000, 4000),
		renewed(2100, 2000, extended(12000), wakeAt(4000)),
		keepAlive(4000, 4500),
		renewed(4100, 4000, extended(14000), wakeAt(4500)),
		// @4.5: m2 joins.
		tick(4500, core.StopRun{Space: "s", Shard: 1, Term: 8, Reason: core.StopMoved}, wakeAt(6000)),
		inputStep(core.RunStopped{Now: mc.Ms(4600), Space: "s", Shard: 1, Term: 8},
			core.Release{Space: "s", Shard: 1, Term: 8}, wakeAt(6000)),
		inputStep(core.Released{Now: mc.Ms(4700), Space: "s", Shard: 1, Term: 8}, wakeAt(6000)),
		keepAlive(6000, 8000),
		renewed(6100, 6000, extended(16000), wakeAt(8000)),
		keepAlive(8000, 8500),
		renewed(8100, 8000, extended(18000), wakeAt(8500)),
		// @8.5: m2 leaves.
		tick(8500, core.Acquire{Space: "s", Shard: 1}, wakeAt(10000)),
		inputStep(core.Acquired{Now: mc.Ms(8600), Space: "s", Shard: 1, Term: 9},
			core.StartRun{Space: "s", Shard: 1, Term: 9, Deadline: mc.Ms(18000)}, wakeAt(10000)),
	)

	before := assignmentIs("s", "m1", "m1")
	joined := assignmentIs("s", "m1", "m2")
	owned0 := shardIs(0, ownedS0(400, 7))
	checks := stepChecks{
		3:  all(before, nextWakeIs(2000)),
		5:  all(before, owned0, shardIs(1, s1(core.ShardStateOwned, 400, 8, core.StopNone, true))),
		8:  all(before, nextWakeIs(4500)),
		9:  all(before, nextWakeIs(4500)),
		10: all(joined, owned0, shardIs(1, s1(core.ShardStateStopping, 4500, 8, core.StopMoved, false)), nextWakeIs(6000)),
		11: all(joined, shardIs(1, s1(core.ShardStateReleasing, 4600, 8, core.StopMoved, false))),
		12: all(joined, owned0, shardIs(1, core.ShardStatus{Since: mc.Ms(4700), Holder: "h1"})),
		15: all(joined, nextWakeIs(8500)),
		16: all(joined, nextWakeIs(8500)),
		17: all(before, owned0, shardIs(1, core.ShardStatus{State: core.ShardStateAcquiring, Since: mc.Ms(8500), Holder: "h1", Wanted: true}), nextWakeIs(10000)),
		18: all(before, owned0, shardIs(1, s1(core.ShardStateOwned, 8600, 9, core.StopNone, true))),
	}
	runSteps(t, c, checks)

	for i, s := range c.Steps {
		for _, a := range s.Want {
			if w, ok := a.(core.Wake); ok && (w.At == mc.Ms(5000) || w.At == mc.Ms(9000)) {
				t.Errorf("step %d returns %v", i+1, w)
			}
		}
	}
}

// boundView returns a view without slots of member m1 and of m2 with the given bounds.
func boundView(version uint64, joinAt, leaveAt time.Time) core.View {
	return core.View{Version: version, Members: []core.Member{
		{ID: "m1", Slot: -1},
		{ID: "m2", Slot: -1, JoinAt: joinAt, LeaveAt: leaveAt},
	}}
}

// TestBoundaryRules checks which JoinAt and LeaveAt are boundary readings, where the machine recomputes
// and which it wakes for: only those after W and less than 2^62 ns after it, only in a view without
// slots, and only while the session is neither lost nor closed.
func TestBoundaryRules(t *testing.T) {
	// A machine with no session yet: its only other timer is the KeepAlive at @2.
	w := mc.Wall(mc.Ms(200))
	var none time.Time

	t.Run("the earliest reading after W", func(t *testing.T) {
		tests := []struct {
			name string
			view core.View
			want time.Duration
		}{
			{"a JoinAt", boundView(1, w.Add(time.Second), none), mc.Ms(1200)},
			{"a LeaveAt", boundView(1, none, w.Add(time.Second)), mc.Ms(1200)},
			{"1ns after W", boundView(1, w.Add(1), none), mc.Ms(200) + 1},
			{"the earliest of several members' bounds", core.View{Version: 1, Members: []core.Member{
				{ID: "m1", Slot: -1, JoinAt: w.Add(1500 * time.Millisecond), LeaveAt: w.Add(1700 * time.Millisecond)},
				{ID: "m2", Slot: -1, LeaveAt: w.Add(1100 * time.Millisecond)},
				{ID: "m3", Slot: -1, JoinAt: w.Add(1100 * time.Millisecond)},
			}}, mc.Ms(1300)},
			{"the same instant in another location", boundView(1, w.Add(time.Second).In(time.FixedZone("UTC+1", 3600)), none), mc.Ms(1200)},
			{"a bound at W arms nothing", boundView(1, w, none), mc.Ms(2000)},
			{"bounds before W arm nothing", boundView(1, w.Add(-time.Second), w.Add(-1)), mc.Ms(2000)},
			{"a view with slots arms nothing", core.View{
				Version: 1, Members: boundView(1, w.Add(time.Second), w.Add(1500*time.Millisecond)).Members,
				Slots: 1, SlotHolders: []string{"h2"},
			}, mc.Ms(2000)},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				m := core.NewMachine(mc.C(mc.S("s", 1)))
				m.Step(core.Tick{})
				m.Step(core.ViewChanged{Now: mc.Ms(200), View: tc.view, Wall: w})
				if at, armed := m.NextWake(); !armed || at != tc.want {
					t.Errorf("NextWake() = (%v, %v), want (%v, true)", at, armed, tc.want)
				}
			})
		}
	})

	// Readings counted from A = @0.2: a tick 1ns before the reading leaves it the earliest timer, unless
	// it is not a boundary reading, when the next KeepAlive is.
	t.Run("bounds 2^62 ns or more after W", func(t *testing.T) {
		const limit = time.Duration(1) << 62
		tests := []struct {
			name  string
			ahead time.Duration
			armed bool
		}{
			{"2^62 ns - 1ns arms", limit - 1, true},
			{"2^62 ns arms nothing", limit, false},
			{"more arms nothing", limit + time.Hour, false},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				m := core.NewMachine(mc.C(mc.S("s", 1)))
				m.Step(core.Tick{})
				m.Step(core.ViewChanged{Now: mc.Ms(200), View: boundView(1, w.Add(tc.ahead), none), Wall: w})
				reading := mc.Ms(200) + tc.ahead
				got := m.Step(core.Tick{Now: reading - 1})
				want := core.Wake{At: reading - 1 + 2*time.Second}
				if tc.armed {
					want = core.Wake{At: reading}
				}
				if got[len(got)-1] != core.Action(want) {
					t.Errorf("Step(Tick{%v}) = %v, want it to end with %v", reading-1, got, want)
				}
			})
		}
	})

	// A reading after maxReading is one the clock never reaches.
	t.Run("a reading past the clock's ceiling arms nothing", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			ahead time.Duration
			want  time.Duration
		}{
			{"at the ceiling", time.Second, maxReading},
			{"past it", time.Second + 1, maxReading + time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				m := core.NewMachine(mc.C(mc.S("s", 1)))
				m.Step(core.ViewChanged{Now: maxReading - time.Second, View: boundView(1, w.Add(tc.ahead), none), Wall: w})
				if at, armed := m.NextWake(); !armed || at != tc.want {
					t.Errorf("NextWake() = (%v, %v), want (%v, true)", at, armed, tc.want)
				}
			})
		}
	})

	// The view's JoinAt gives m1 the shard at @1.2. A step past the reading recomputes at its own reading,
	// once; a later view replaces the readings.
	t.Run("a step past a reading recomputes, and a later view replaces the readings", func(t *testing.T) {
		joins := core.View{Version: 1, Members: []core.Member{{ID: "m1", Slot: -1, JoinAt: w.Add(time.Second)}}}
		runSteps(t, scenario(
			keepAlive(0, 2000),
			renewed(100, 0, extended(10000), wakeAt(2000)),
			viewed(200, joins, wakeAt(1200)),
			tick(1000, wakeAt(1200)),
			renewed(1700, 1000, extended(11000), acquireS0(), wakeAt(2000)),
			viewed(1800, boundView(2, mc.Wall(mc.Ms(1900)), none), wakeAt(1900)),
			viewed(1850, mc.Vm(3, "m1"), wakeAt(2000)),
		), stepChecks{
			4: assignmentIs("s", ""),
			5: all(assignmentIs("s", "m1"), nextWakeIs(2000)),
			6: nextWakeIs(1900),
			7: nextWakeIs(2000),
		})
	})

	// m1's window gives the readings @1.2 and @1.7, and m2's JoinAt @2.7. A Tick at @1.8 passes the
	// first two at once: the machine recomputes once, at @1.8, where m1 has left, and wakes for neither,
	// but for the KeepAlive at @2, and then for @2.7.
	t.Run("a step past several readings", func(t *testing.T) {
		v := core.View{Version: 1, Members: []core.Member{
			{ID: "m1", Slot: -1, JoinAt: w.Add(time.Second), LeaveAt: w.Add(1500 * time.Millisecond)},
			{ID: "m2", Slot: -1, JoinAt: w.Add(2500 * time.Millisecond)},
		}}
		m := core.NewMachine(mc.C(mc.S("s", 1)))
		m.Step(core.Tick{})
		for _, st := range []struct {
			in     core.Input
			holder string
			wake   time.Duration
		}{
			{core.ViewChanged{Now: mc.Ms(200), View: v, Wall: w}, "", mc.Ms(1200)},
			{core.Tick{Now: mc.Ms(1800)}, "", mc.Ms(2000)},
			{core.Tick{Now: mc.Ms(2000)}, "", mc.Ms(2700)},
			{core.Tick{Now: mc.Ms(2700)}, "m2", mc.Ms(4000)},
		} {
			m.Step(st.in)
			if got := m.Assignment("s"); len(got) != 1 || got[0] != st.holder {
				t.Errorf("after Step(%#v): Assignment(%q) = %q, want [%q]", st.in, "s", got, st.holder)
			}
			if at, armed := m.NextWake(); !armed || at != st.wake {
				t.Errorf("after Step(%#v): NextWake() = (%v, %v), want (%v, true)", st.in, at, armed, st.wake)
			}
		}
	})

	// A lost session arms no boundary reading: the only timer left is the stuck time of the run the
	// loss stopped, @11.
	t.Run("a lost session arms nothing", func(t *testing.T) {
		runSteps(t, scenario(append(mc.Boot(7, mc.S("s", 1)),
			viewed(500, boundView(2, mc.Wall(mc.Ms(1500)), none), wakeAt(1500)),
			failed(1000, core.CauseLost, stopLostS0(), wakeAt(11000)),
			tick(1500, wakeAt(11000)),
		)...), stepChecks{
			5: nextWakeIs(1500),
			6: all(sessionIs(1000, core.SessionStateLost, 10000, core.CauseLost), nextWakeIs(11000)),
			7: nextWakeIs(11000),
		})
	})

	// A closing session still arms it, beside the CloseSession repeat at @2.3; a closed one arms nothing.
	t.Run("a closing session arms it, a closed one nothing", func(t *testing.T) {
		runSteps(t, scenarioIn(mc.C(),
			keepAlive(0, 2000),
			renewed(100, 0, extended(10000), wakeAt(2000)),
			viewed(200, boundView(1, w.Add(time.Second), none), wakeAt(1200)),
			drained(300, core.CloseSession{}, wakeAt(1200)),
			tick(1200, wakeAt(2300)),
			sessionClosed(1300),
		), stepChecks{
			4: sessionIs(300, core.SessionStateClosing, 10000, core.CauseNone),
			6: closedAt(1300, 10000),
		})
	})
}
