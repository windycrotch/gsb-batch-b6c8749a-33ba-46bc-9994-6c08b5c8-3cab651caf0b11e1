// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package membershiptest

import (
	"errors"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// The cases below are MEM-540's 4 Phase 3 cases. Each takes now, the wall time at its start in
// UTC truncated to whole milliseconds, and the times J = now - 1h and K = now + 1h, so that a
// membership that keeps times at millisecond precision carries them unchanged (MEM-400).

// scheduleTimes returns MEM-540's times now, J and K for a case starting now.
func scheduleTimes() (now, j, k time.Time) {
	now = time.Now().UTC().Truncate(time.Millisecond)
	return now, now.Add(-time.Hour), now.Add(time.Hour)
}

// scheduled returns member i of the group with JoinAt and LeaveAt set to joinAt and leaveAt.
func scheduled(i int, joinAt, leaveAt time.Time) core.Member {
	m := self(i)
	m.JoinAt = joinAt
	m.LeaveAt = leaveAt
	return m
}

// scheduleVerbatim: members that join with JoinAt and LeaveAt set, one in its window and one not
// yet in it, show those times unchanged in the views of every instance that joined (MEM-400).
func scheduleVerbatim(e *env) {
	_, j, k := scheduleTimes()
	ma, mb := scheduled(0, j, k), scheduled(1, k, time.Time{})
	e.joinAs("a", ma)
	wa := e.watch("a")
	e.joinAs("b", mb)
	wb := e.watch("b")
	wa.eventually(lists(ma, mb))
	wb.eventually(lists(ma, mb))
}

// scheduleNoFilter: a member whose window has passed and one whose window has not started stay
// listed on every instance that joined (MEM-410).
func scheduleNoFilter(e *env) {
	_, j, k := scheduleTimes()
	ma, mb := scheduled(0, j.Add(-time.Hour), j), scheduled(1, k, time.Time{})
	e.joinAs("a", ma)
	wa := e.watch("a")
	e.joinAs("b", mb)
	wb := e.watch("b")
	wa.eventually(lists(ma, mb))
	wb.eventually(lists(ma, mb))
}

// scheduleNoTimeViews: no view comes when a scheduled time passes (MEM-420). Member a leaves and
// member b joins at T = now + 500ms. Once both instances show both members, no new view may
// arrive on either until Settle plus another 500ms after T.
func scheduleNoTimeViews(e *env) {
	now, _, _ := scheduleTimes()
	at := now.Add(500 * time.Millisecond)
	ma, mb := scheduled(0, time.Time{}, at), scheduled(1, at, time.Time{})
	e.joinAs("a", ma)
	wa := e.watch("a")
	e.joinAs("b", mb)
	wb := e.watch("b")
	wa.eventually(lists(ma, mb))
	wb.eventually(lists(ma, mb))

	// Both joins have settled on both instances, so no change is left to make a view.
	end := at.Add(e.f.Settle + 500*time.Millisecond)
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	for {
		select {
		case v, ok := <-wa.ch:
			wa.noTimeView(v, ok, at)
		case v, ok := <-wb.ch:
			wb.noTimeView(v, ok, at)
		case <-timer.C:
			return
		}
	}
}

// noTimeView fails the case with v, received on w (ok false when the channel closed), while
// scheduleNoTimeViews waits for no view.
func (w *watcher) noTimeView(v core.View, ok bool, at time.Time) {
	w.e.t.Helper()
	if !ok {
		w.e.t.Fatalf("view %d on %s: a closed channel, want an open channel and no new view when %v passes",
			w.last.Version, w.name, at)
	}
	w.e.t.Fatalf("view %d on %s: a new view after view %d, %s, want no new view when %v passes",
		v.Version, w.name, w.last.Version, fmtMembers(v), at)
}

// leaveAtSet: LeaveAt sets the member's LeaveAt on every instance, the same value again makes no
// view, the zero time clears it, a time not after JoinAt is an error wrapping
// core.ErrInvalidMember that changes nothing, and LeaveAt before Join is an error.
func leaveAtSet(e *env) {
	_, j, k := scheduleTimes()
	e.join("a")
	wa := e.watch("a")
	e.join("b")
	wb := e.watch("b")
	ws := []*watcher{wa, wb}
	e.eventuallyAll(ws, lists(self(0), self(1)))

	e.leaveAt("a", k)
	e.eventuallyAll(ws, lists(scheduled(0, time.Time{}, k), self(1)))
	e.leaveAt("a", k)
	e.quietAll(ws)

	e.leaveAt("a", time.Time{})
	e.eventuallyAll(ws, lists(self(0), self(1)))

	mc := scheduled(2, k, time.Time{})
	e.joinAs("c", mc)
	wc := e.watch("c")
	ws = append(ws, wc)
	e.eventuallyAll(ws, lists(self(0), self(1), mc))
	if err := e.scheduler("c").LeaveAt(e.ctx, j); !errors.Is(err, core.ErrInvalidMember) {
		e.t.Fatalf("LeaveAt(ctx, %v) = %s, want an error wrapping %s", j, errText(err), core.ErrInvalidMember)
	}
	if err := e.scheduler("x").LeaveAt(e.ctx, k); err == nil {
		e.t.Fatalf("LeaveAt(ctx, %v) = nil, want an error", k)
	}
	e.quietAll(ws)
}

// leaveAt checks that the instance called name sets LeaveAt to t.
func (e *env) leaveAt(name string, t time.Time) {
	e.t.Helper()
	if err := e.scheduler(name).LeaveAt(e.ctx, t); err != nil {
		e.t.Fatalf("LeaveAt(ctx, %v) = %s, want nil", t, errText(err))
	}
}

// scheduler returns the instance called name as a tenure.LeaveScheduler. The case runs only when
// instance a implements it, and Fixture.New makes every instance alike.
func (e *env) scheduler(name string) tenure.LeaveScheduler {
	e.t.Helper()
	s, ok := e.inst(name).(tenure.LeaveScheduler)
	if !ok {
		e.t.Fatalf("membershiptest: instance %s does not implement tenure.LeaveScheduler", name)
	}
	return s
}

// eventuallyAll waits, on each of ws in turn, for a view that meets c.
func (e *env) eventuallyAll(ws []*watcher, c cond) {
	e.t.Helper()
	for _, w := range ws {
		w.eventually(c)
	}
}

// quietAll waits Settle once and then checks that no new view is waiting on any of ws.
func (e *env) quietAll(ws []*watcher) {
	e.t.Helper()
	time.Sleep(e.f.Settle)
	for _, w := range ws {
		w.noView()
	}
}
