// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// noView fails the test when ch holds a view.
func noView(t *testing.T, ch <-chan core.View, after string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Errorf("view %s after %s, want none", describe(v), after)
	default:
	}
}

// m0Of returns m0 of the view ch holds, failing the test when ch holds no view or the view does
// not list m0.
func m0Of(t *testing.T, ch <-chan core.View) core.Member {
	t.Helper()
	v := latest(t, ch)
	m, ok := find(v, "m0")
	if !ok {
		t.Fatalf("view %s does not list m0", describe(v))
	}
	return m
}

// quietPair returns two joined members, c (m0) and d (m1), whose broadcasts memberlist never
// sends: neither probes, and c gossips to no node. A change of c reaches d only by push/pull,
// so c's SetDraining and LeaveAt wait until their context ends. It also returns d's channel.
func quietPair(t *testing.T) (c *gossip.Membership, dw <-chan core.View) {
	t.Helper()
	quiet := func(c *memberlist.Config) {
		fastTune(c)
		c.ProbeInterval = time.Hour
		c.GossipNodes = 0
	}
	cfg := testConfig()
	cfg.Tune = quiet
	c = newMembership(t, cfg)
	mustJoin(t, c, member("m0"))
	cfg = testConfig(c.GossipAddr())
	cfg.Tune = quiet
	d := newMembership(t, cfg)
	mustJoin(t, d, member("m1"))
	dw = mustWatch(t, d)
	waitView(t, dw, "m0 and m1", hasIDs("m0", "m1"))
	return c, dw
}

// TestATGSP10VersionsCoalesce checks that 50 changes a receiver does not read leave one view in
// its channel: the newest, with a Version for each change.
func TestATGSP10VersionsCoalesce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	unread := mustWatch(t, a)
	v0 := latest(t, unread)

	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 50; i++ {
		if err := a.LeaveAt(ctx, base.Add(time.Duration(i)*time.Millisecond)); err != nil {
			t.Fatalf("LeaveAt #%d = %v", i, err)
		}
	}
	v := latest(t, unread)
	last := base.Add(50 * time.Millisecond)
	if m0, _ := find(v, "m0"); v.Version != v0.Version+50 || !m0.LeaveAt.Equal(last) {
		t.Errorf("unread channel holds %s with LeaveAt %v, want Version %d with %v", describe(v), m0.LeaveAt, v0.Version+50, last)
	}
	noView(t, unread, "the newest view")

	// The same on a member the changes reach by gossip: its unread channel ends with the newest.
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	bw := mustWatch(t, b)
	waitView(t, bw, "m0 and m1", hasIDs("m0", "m1"))
	for i := 51; i <= 100; i++ {
		if err := a.SetDraining(ctx, i%2 == 0); err != nil {
			t.Fatalf("SetDraining #%d = %v", i, err)
		}
	}
	waitView(t, bw, "m0 draining", func(v core.View) bool {
		m0, _ := find(v, "m0")
		return m0.Draining && m0.LeaveAt.Equal(last)
	})
	noView(t, bw, "the newest view")
}

// TestATGSP12Draining checks SetDraining: refused before Join, shown in the local view before it
// returns, spread to the other members, nothing for the value it already has, kept when ctx
// ends first, and refused after Leave.
func TestATGSP12Draining(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	a := newMembership(t, testConfig())
	if err := a.SetDraining(ctx, true); !errors.Is(err, gossip.ErrNotJoined) || err.Error() != "gossip: not joined" {
		t.Errorf("SetDraining() before Join = %v, want gossip.ErrNotJoined", err)
	}
	aw := mustWatch(t, a)
	mustJoin(t, a, member("m0"))
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	bw := mustWatch(t, b)
	waitView(t, aw, "m0 and m1 on a", hasIDs("m0", "m1"))
	waitView(t, bw, "m0 and m1 on b", hasIDs("m0", "m1"))

	isDraining := func(want bool) func(core.View) bool {
		return func(v core.View) bool {
			m0, ok := find(v, "m0")
			return ok && m0.Draining == want && hasIDs("m0", "m1")(v)
		}
	}
	for _, draining := range []bool{true, false} {
		if err := a.SetDraining(ctx, draining); err != nil {
			t.Fatalf("SetDraining(%v) = %v", draining, err)
		}
		// The local view has the change when SetDraining returns; the member stays listed.
		v := latest(t, aw)
		if m0, _ := find(v, "m0"); !isDraining(draining)(v) {
			t.Errorf("a's view right after SetDraining(%v) = %s, m0 %+v", draining, describe(v), m0)
		}
		waitView(t, bw, fmt.Sprintf("m0 with Draining %v on b", draining), isDraining(draining))

		// The value it already has: no view.
		if err := a.SetDraining(ctx, draining); err != nil {
			t.Fatalf("second SetDraining(%v) = %v", draining, err)
		}
		noView(t, aw, fmt.Sprintf("a repeated SetDraining(%v)", draining))
	}

	// When ctx ends before the change goes out, the change stays and still spreads.
	c, dw := quietPair(t)
	short, cancelShort := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelShort()
	if err := c.SetDraining(short, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("SetDraining(true) with a short deadline = %v, want context.DeadlineExceeded", err)
	}
	cw := mustWatch(t, c)
	if m0 := m0Of(t, cw); !m0.Draining {
		t.Errorf("c's view after the deadline lists %+v, want m0 draining", m0)
	}
	waitView(t, dw, "m0 draining on d", isDraining(true))

	// The value it already has sends nothing, so there is no broadcast to wait for.
	again, cancelAgain := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelAgain()
	if err := c.SetDraining(again, true); err != nil {
		t.Errorf("repeated SetDraining(true) on c = %v, want nil at once", err)
	}

	// Leave ends a wait for the broadcast with tenure.ErrClosed.
	waiting := make(chan error, 1)
	go func() { waiting <- c.SetDraining(ctx, false) }()
	time.Sleep(100 * time.Millisecond)
	leaveCtx, cancelLeave := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelLeave()
	if err := c.Leave(leaveCtx); err != nil {
		t.Fatalf("c.Leave() = %v", err)
	}
	select {
	case err := <-waiting:
		if !errors.Is(err, tenure.ErrClosed) {
			t.Errorf("SetDraining(false) waiting when Leave came = %v, want tenure.ErrClosed", err)
		}
	case <-time.After(settle):
		t.Fatal("SetDraining(false) still waiting after Leave returned")
	}

	// After Leave.
	if err := a.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	if err := a.SetDraining(ctx, true); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("SetDraining() after Leave = %v, want tenure.ErrClosed", err)
	}
}

// TestATGSP13ScheduledLeave checks LeaveAt: refused before Join, millisecond precision in UTC,
// the JoinAt rule on the truncated time, nothing for the value it already has, a past time
// allowed, the zero time clearing it, kept when ctx ends first, and refused after Leave.
func TestATGSP13ScheduledLeave(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	a := newMembership(t, testConfig())
	if err := a.LeaveAt(ctx, time.Now().Add(time.Hour)); !errors.Is(err, gossip.ErrNotJoined) {
		t.Errorf("LeaveAt() before Join = %v, want gossip.ErrNotJoined", err)
	}
	join := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	self := member("m0")
	self.JoinAt = join
	aw := mustWatch(t, a)
	mustJoin(t, a, self)
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	bw := mustWatch(t, b)
	waitView(t, aw, "m0 and m1 on a", hasIDs("m0", "m1"))
	waitView(t, bw, "m0 and m1 on b", hasIDs("m0", "m1"))

	// Not after JoinAt, also once truncated to milliseconds: refused, no view.
	const invalid = `gossip: LeaveAt: core: invalid member "m0": LeaveAt is not after JoinAt`
	for _, at := range []time.Time{join, join.Add(-time.Hour), join.Add(999 * time.Microsecond)} {
		if err := a.LeaveAt(ctx, at); err == nil || err.Error() != invalid || !errors.Is(err, core.ErrInvalidMember) {
			t.Errorf("LeaveAt(%v) = %v, want %q wrapping core.ErrInvalidMember", at, err, invalid)
		}
	}
	noView(t, aw, "refused LeaveAt calls")

	leaveAt := func(id string, want time.Time) func(core.View) bool {
		return func(v core.View) bool {
			m, ok := find(v, id)
			return ok && m.LeaveAt.Equal(want) && hasIDs("m0", "m1")(v)
		}
	}
	// Set in another location with sub-millisecond digits: truncated, in UTC, on every member.
	east := time.FixedZone("east", 3*3600)
	at := join.Add(time.Hour + 1700*time.Microsecond).In(east)
	want := join.Add(time.Hour + time.Millisecond)
	if err := a.LeaveAt(ctx, at); err != nil {
		t.Fatalf("LeaveAt(%v) = %v", at, err)
	}
	if m0 := m0Of(t, aw); !m0.LeaveAt.Equal(want) || m0.LeaveAt.Location() != time.UTC {
		t.Errorf("a's view right after LeaveAt lists m0 with LeaveAt %v, want %v in UTC", m0.LeaveAt, want)
	}
	v := waitView(t, bw, "m0's LeaveAt on b", leaveAt("m0", want))
	if m0, _ := find(v, "m0"); m0.LeaveAt.Location() != time.UTC {
		t.Errorf("b's view lists m0 with LeaveAt %v, want UTC", m0.LeaveAt)
	}

	// The same instant once truncated: no view.
	if err := a.LeaveAt(ctx, want.Add(999*time.Microsecond)); err != nil {
		t.Fatalf("LeaveAt(same millisecond) = %v", err)
	}
	noView(t, aw, "LeaveAt of the same millisecond")

	// A time in the past is allowed, and the member stays listed.
	past := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	if err := b.LeaveAt(ctx, past); err != nil {
		t.Fatalf("b.LeaveAt(past) = %v", err)
	}
	waitView(t, aw, "m1's past LeaveAt on a", leaveAt("m1", past))

	// The zero time clears it.
	if err := a.LeaveAt(ctx, time.Time{}); err != nil {
		t.Fatalf("LeaveAt(zero) = %v", err)
	}
	if m0 := m0Of(t, aw); !m0.LeaveAt.IsZero() {
		t.Errorf("a's view after LeaveAt(zero) lists m0 with LeaveAt %v, want none", m0.LeaveAt)
	}
	waitView(t, bw, "m0 without LeaveAt on b", leaveAt("m0", time.Time{}))

	// When ctx ends before the change goes out, the change stays and still spreads.
	c, dw := quietPair(t)
	short, cancelShort := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelShort()
	if err := c.LeaveAt(short, want); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("LeaveAt() with a short deadline = %v, want context.DeadlineExceeded", err)
	}
	if m0 := m0Of(t, mustWatch(t, c)); !m0.LeaveAt.Equal(want) {
		t.Errorf("c's view after the deadline lists m0 with LeaveAt %v, want %v", m0.LeaveAt, want)
	}
	waitView(t, dw, "m0's LeaveAt on d", leaveAt("m0", want))

	// The value it already has sends nothing, so there is no broadcast to wait for.
	again, cancelAgain := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelAgain()
	if err := c.LeaveAt(again, want.Add(time.Microsecond)); err != nil {
		t.Errorf("repeated LeaveAt() on c = %v, want nil at once", err)
	}

	// After Leave.
	if err := a.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	if err := a.LeaveAt(ctx, want); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("LeaveAt() after Leave = %v, want tenure.ErrClosed", err)
	}
}

// TestATGSP20Propagation checks the estimate RetransmitMult × ⌈log10(n+1)⌉ × GossipInterval: with
// the LAN defaults for 1, 10 and 100 members, and with tuned values, n being the latest view's
// member count, or 1 before Join and after Leave.
func TestATGSP20Propagation(t *testing.T) {
	lan := newMembership(t, gossip.Config{})
	if got := lan.Propagation(); got != 800*time.Millisecond {
		t.Errorf("LAN Propagation() before Join = %v, want 800ms", got)
	}
	for n, want := range map[int]time.Duration{1: 800 * time.Millisecond, 9: 800 * time.Millisecond,
		10: 1600 * time.Millisecond, 99: 1600 * time.Millisecond, 100: 2400 * time.Millisecond} {
		if got := gossip.PropagationOf(lan, n); got != want {
			t.Errorf("LAN estimate for %d members = %v, want %v", n, got, want)
		}
	}

	// Tuned: RetransmitMult 3 and GossipInterval 200ms give 600ms per round.
	tuned := func(c *memberlist.Config) {
		fastTune(c)
		c.RetransmitMult = 3
		c.GossipInterval = 200 * time.Millisecond
	}
	cfg := testConfig()
	cfg.Tune = tuned
	a := newMembership(t, cfg)
	if got := a.Propagation(); got != 600*time.Millisecond {
		t.Errorf("tuned Propagation() before Join = %v, want 600ms", got)
	}
	aw := mustWatch(t, a)
	mustJoin(t, a, member("m0"))
	if got := a.Propagation(); got != 600*time.Millisecond {
		t.Errorf("tuned Propagation() alone = %v, want 600ms", got)
	}
	ids := []string{"m0"}
	for i := 1; i < 10; i++ {
		cfg := testConfig(a.GossipAddr())
		cfg.Tune = tuned
		id := fmt.Sprintf("m%d", i)
		mustJoin(t, newMembership(t, cfg), member(id))
		ids = append(ids, id)
	}
	waitView(t, aw, "ten members", hasIDs(ids...))
	if got := a.Propagation(); got != 1200*time.Millisecond {
		t.Errorf("tuned Propagation() with ten members = %v, want 1.2s", got)
	}
	if err := a.Leave(context.Background()); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	if got := a.Propagation(); got != 600*time.Millisecond {
		t.Errorf("tuned Propagation() after Leave = %v, want 600ms", got)
	}
}

// TestConcurrentChanges checks that concurrent SetDraining and LeaveAt calls leave memberlist
// gossiping the member's latest record, so every member ends with the data the member's own view
// shows.
func TestConcurrentChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	aw, bw := mustWatch(t, a), mustWatch(t, b)
	waitView(t, aw, "m0 and m1 on a", hasIDs("m0", "m1"))
	waitView(t, bw, "m0 and m1 on b", hasIDs("m0", "m1"))

	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 40 {
				var err error
				if g%2 == 0 {
					err = a.LeaveAt(ctx, base.Add(time.Duration(g*1000+i)*time.Millisecond))
				} else {
					err = a.SetDraining(ctx, i%2 == 0)
				}
				if err != nil {
					t.Errorf("goroutine %d, change %d: %v", g, i, err)
					return
				}
			}
		})
	}
	wg.Wait()

	gossiped, record := gossip.SelfData(a)
	if !bytes.Equal(gossiped, record) {
		t.Errorf("memberlist gossips m0 as %x, want its latest record %x", gossiped, record)
	}
	want, err := gossip.DecodeMember("m0", record)
	if err != nil {
		t.Fatalf("decoding m0's record: %v", err)
	}
	if got := m0Of(t, aw); got.Draining != want.Draining || !got.LeaveAt.Equal(want.LeaveAt) {
		t.Errorf("a's view lists m0 with Draining %v and LeaveAt %v, want %v and %v", got.Draining, got.LeaveAt, want.Draining, want.LeaveAt)
	}
	waitView(t, bw, "m0's latest record on b", func(v core.View) bool {
		m0, _ := find(v, "m0")
		return m0.Draining == want.Draining && m0.LeaveAt.Equal(want.LeaveAt)
	})

	// A change whose ctx ends while it waits behind another member's broadcast still goes out.
	c, dw := quietPair(t)
	first, cancelFirst := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelFirst()
	firstDone := make(chan error, 1)
	go func() { firstDone <- c.SetDraining(first, true) }()
	time.Sleep(50 * time.Millisecond)
	second, cancelSecond := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelSecond()
	at := base.Add(time.Hour)
	if err := c.LeaveAt(second, at); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("LeaveAt() behind SetDraining = %v, want context.DeadlineExceeded", err)
	}
	if err := <-firstDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("SetDraining(true) = %v, want context.DeadlineExceeded", err)
	}
	waitView(t, dw, "m0 draining with its LeaveAt on d", func(v core.View) bool {
		m0, _ := find(v, "m0")
		return m0.Draining && m0.LeaveAt.Equal(at)
	})
}
