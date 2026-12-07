// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Draining, scheduled leave and propagation (GSP-500 to GSP-520, GSP-700).
//
// SetDraining and LeaveAt change the run's own record and the local view under mu, then call
// memberlist's UpdateNode without mu: UpdateNode asks NodeMeta for the new encoding and fires
// the member's own update event, both of which take mu. UpdateNode calls never overlap: see send.

var (
	_ tenure.Membership           = (*Membership)(nil)
	_ tenure.LeaveScheduler       = (*Membership)(nil)
	_ tenure.PropagationEstimator = (*Membership)(nil)
)

// updateTimeout is how long SetDraining and LeaveAt let memberlist wait for the change to go out
// when ctx has no deadline.
const updateTimeout = 5 * time.Second

// SetDraining sets Draining of the member that joined. The local view shows the change before
// SetDraining returns, and gossip spreads it to the other members: SetDraining waits until
// memberlist has sent it to other members, or until ctx ends, when it returns ctx.Err() and the
// change stays and keeps spreading. Setting the value it already has sends nothing and makes no
// new view. When ctx has no deadline, SetDraining waits at most 5s and then returns an error, the
// change staying as well; when Leave stops gossip meanwhile, it returns tenure.ErrClosed.
//
// SetDraining checks, in order: ctx, that the Membership has not left (tenure.ErrClosed), and that
// it has joined (ErrNotJoined).
func (m *Membership) SetDraining(ctx context.Context, draining bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.change(ctx, func(self *core.Member) (bool, error) {
		if self.Draining == draining {
			return false, nil
		}
		self.Draining = draining
		return true, nil
	})
}

// LeaveAt sets LeaveAt of the member that joined to t, truncated to milliseconds, or clears it
// when t is the zero time. A t in the past is allowed. The local view shows the change before
// LeaveAt returns, and gossip spreads it to the other members: LeaveAt waits until memberlist
// has sent it to other members, or until ctx ends, when it returns ctx.Err() and the change stays
// and keeps spreading. A t that is the current value once truncated sends nothing and makes no
// new view. When ctx has no deadline, LeaveAt waits at most 5s and then returns an error, the
// change staying as well; when Leave stops gossip meanwhile, it returns tenure.ErrClosed.
//
// LeaveAt checks, in order: ctx, that the Membership has not left (tenure.ErrClosed), that it has
// joined (ErrNotJoined), and that the member with the truncated t is valid: a t not after the
// member's JoinAt returns an error that wraps core.ErrInvalidMember.
func (m *Membership) LeaveAt(ctx context.Context, t time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t = wireTime(t)
	return m.change(ctx, func(self *core.Member) (bool, error) {
		next := *self
		next.LeaveAt = t
		if err := next.Validate(); err != nil {
			return false, fmt.Errorf("gossip: LeaveAt: %w", err)
		}
		if self.LeaveAt.Equal(t) {
			return false, nil
		}
		*self = next
		return true, nil
	})
}

// change applies edit to a copy of the run's own record. When edit reports a change, the copy
// becomes the record and the local view, and change spreads it with update. edit runs under mu.
func (m *Membership) change(ctx context.Context, edit func(self *core.Member) (changed bool, err error)) error {
	m.mu.Lock()
	r := m.cur
	switch {
	case m.closed:
		m.mu.Unlock()
		return tenure.ErrClosed
	case r == nil || !r.joined:
		m.mu.Unlock()
		return ErrNotJoined
	}
	self := r.self
	changed, err := edit(&self)
	if err != nil || !changed {
		m.mu.Unlock()
		return err
	}
	r.self = self
	r.changes++
	seq := r.changes
	m.nodes[self.ID] = self
	m.publish()
	m.mu.Unlock()
	return m.update(ctx, r, seq)
}

// update has memberlist gossip the run's record with change seq and waits until memberlist has
// sent it, ctx ends or Leave stops the run. memberlist's wait cannot be interrupted: it runs on
// its own, bounded by ctx's deadline or updateTimeout, and its broadcast stays queued when it
// ends.
func (m *Membership) update(ctx context.Context, r *run, seq uint64) error {
	done := make(chan error, 1)
	go func() { done <- r.send(ctx, seq) }()
	select {
	case err := <-done:
		switch {
		case err == nil, errors.Is(err, tenure.ErrClosed):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		}
		if _, ok := ctx.Deadline(); ok {
			// memberlist's wait ended at ctx's deadline, maybe just before ctx itself.
			<-ctx.Done()
			return ctx.Err()
		}
		return fmt.Errorf("gossip: update: %w", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-r.halted.Done():
		return tenure.ErrClosed
	}
}

// send has memberlist broadcast the run's record, unless a broadcast that memberlist finished
// already carried change seq or a later one. One send runs at a time: memberlist's UpdateNode
// reads the own node's state without its lock, and of two overlapping calls, one that takes its
// incarnation number after the other but its metadata before makes memberlist gossip an older
// record, while one whose alive message comes second with the lower incarnation is dropped and
// waits for its whole timeout. When ctx has ended, the broadcast is queued without a wait.
func (r *run) send(ctx context.Context, seq uint64) error {
	r.sending.Lock()
	defer r.sending.Unlock()
	m := r.m
	m.mu.Lock()
	sent, list := r.sent, r.list
	m.mu.Unlock()
	switch {
	case sent >= seq:
		return nil
	case r.halted.Err() != nil:
		return tenure.ErrClosed
	}
	timeout := time.Millisecond
	if ctx.Err() == nil {
		timeout = timeoutOf(ctx, updateTimeout)
	}
	if err := list.UpdateNode(timeout); err != nil {
		return err
	}
	m.mu.Lock()
	r.sent = max(r.sent, r.encoded)
	m.mu.Unlock()
	return nil
}

// Propagation returns how long a change of one member takes to reach every member, as memberlist
// spreads it: RetransmitMult × ⌈log10(n+1)⌉ × GossipInterval of the effective memberlist
// configuration, n being the number of members in the latest view, or 1 before Join and after
// Leave. With the LAN profile's defaults it is 800ms for one member, 1.6s for 10 and 2.4s for
// 100.
func (m *Membership) Propagation() time.Duration {
	n := 1
	m.mu.Lock()
	if m.cur != nil && m.cur.joined {
		n = max(len(m.members), 1)
	}
	m.mu.Unlock()
	return propagation(m.conf, n)
}

// propagation returns GSP-700's estimate for n members under c.
func propagation(c *memberlist.Config, n int) time.Duration {
	rounds := int(math.Ceil(math.Log10(float64(n + 1))))
	return time.Duration(c.RetransmitMult*rounds) * c.GossipInterval
}
