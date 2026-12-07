// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/membershiptest"
	"github.com/hmdsefi/tenure/storetest"
)

// The storetest fixture's Slack and the membershiptest fixture's Settle (ETC-800).
const (
	storeSlack = 750 * time.Millisecond
	settle     = 500 * time.Millisecond
)

// storeFixture returns ETC-800's storetest fixture for one case: a fresh prefix, a Store on one
// recorded client and a Peer on a second, timing T, a Slack of 750 ms and DeleteRecord deleting
// both keys of the record in one transaction through the raw client; Advance and SetWall are
// nil, as etcd's clock is real.
func storeFixture(t *testing.T) storetest.Fixture {
	e := newEtcd(t)
	c1, _ := e.client(t)
	c2, _ := e.client(t)
	return storetest.Fixture{
		Store:  NewStore(c1, e.prefix),
		Peer:   func() tenure.Store { return NewStore(c2, e.prefix) },
		Timing: T,
		Slack:  storeSlack,
		DeleteRecord: func(space string, shard int) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := e.raw.Txn(ctx).Then(
				clientv3.OpDelete(holderKey(e.prefix, space, shard)),
				clientv3.OpDelete(termKey(e.prefix, space, shard)),
			).Commit(); err != nil {
				t.Errorf("delete record %s/%d: %v", space, shard, err)
			}
		},
	}
}

// TestATETC21StoreConformance runs the storetest conformance suite against Stores on a real etcd
// server (ETC-800), the Store implementing tenure.SlotStore and tenure.Watcher. Only the cases
// that need Advance or SetWall skip, as etcd's clock cannot be moved. The acceptance test's
// steps were written from the issue's text: the original text is unavailable.
func TestATETC21StoreConformance(t *testing.T) {
	etcdEndpoints(t)
	storetest.Run(t, storeFixture)
}

// membersFixture returns ETC-800's membershiptest fixture for one case: a fresh prefix, every
// instance a Members with timing T on a client of its own, as an Observer, with a Settle of
// 500 ms. When the case ends, every instance leaves, so its goroutines stop.
func membersFixture(t *testing.T) membershiptest.Fixture {
	e := newEtcd(t)
	return membershiptest.Fixture{
		New: func() tenure.Membership {
			c, _ := e.client(t)
			m := NewMembers(c, e.prefix, WithTiming(T))
			t.Cleanup(func() { leaveAtEnd(t, m) })
			return m
		},
		Observer: true,
		Settle:   settle,
	}
}

// leaveAtEnd leaves m when its test ends and checks that none of its goroutines runs then.
func leaveAtEnd(t *testing.T, m *Members) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Leave(ctx); err != nil {
		t.Errorf("Leave at the end: %v", err)
	}
	m.mu.Lock()
	running := m.loop != nil || m.keeper != nil
	m.mu.Unlock()
	if running {
		t.Error("the Members' keeper or view loop is set after Leave")
	}
	stopped := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Error("a goroutine of the Members runs after Leave")
	}
}

// TestATETC21MembershipConformance runs the membershiptest conformance suite against Members on a
// real etcd server (ETC-800), as an Observer. Only Propagation/Estimate and LeaveAt/Set skip:
// Members implements neither tenure.PropagationEstimator nor tenure.LeaveScheduler. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATETC21MembershipConformance(t *testing.T) {
	etcdEndpoints(t)
	if _, ok := any(NewMembers(nil, "/p")).(tenure.PropagationEstimator); ok {
		t.Fatal("Members implements tenure.PropagationEstimator")
	}
	if _, ok := any(NewMembers(nil, "/p")).(tenure.LeaveScheduler); ok {
		t.Fatal("Members implements tenure.LeaveScheduler")
	}
	membershiptest.Run(t, func(t *testing.T, _ []string) membershiptest.Fixture { return membersFixture(t) })
}
