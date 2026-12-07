// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/membershiptest"
	"github.com/hmdsefi/tenure/storetest"
)

// pollInterval and settle are the membershiptest fixture's poll interval and Settle: a change
// reaches another Members' views at its next poll.
const (
	pollInterval = 100 * time.Millisecond
	settle       = 5 * pollInterval
)

// storeFixture returns PGS-800's storetest fixture for one case: a fresh schema, a Store of a
// new group on one recorded *sql.DB and a Peer on a second, timing T, a Slack of 250 ms and
// DeleteRecord through the raw *sql.DB; Advance and SetWall are nil, as the database's clock is
// real. Every recorder the fixture makes is passed to onRecorder, when it is set.
func storeFixture(t *testing.T, onRecorder func(*recorder)) storetest.Fixture {
	d := newDB(t)
	g := group()
	newStore := func() tenure.Store {
		s, rec := d.store(t, g)
		if onRecorder != nil {
			onRecorder(rec)
		}
		return s
	}
	return storetest.Fixture{
		Store:  newStore(),
		Peer:   newStore,
		Timing: T,
		Slack:  250 * time.Millisecond,
		DeleteRecord: func(space string, shard int) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := d.raw.ExecContext(ctx, "DELETE FROM tenure_shards WHERE grp = $1 AND space = $2 AND shard = $3", g, space, shard); err != nil {
				t.Errorf("delete record %s/%d: %v", space, shard, err)
			}
		},
	}
}

// TestATPGS25StoreConformance runs the storetest conformance suite against Stores on real
// PostgreSQL (PGS-800). Only the cases that need Advance, SetWall or tenure.Watcher skip: a
// database's clock cannot be moved, and the Store does not implement tenure.Watcher. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS25StoreConformance(t *testing.T) {
	postgresURL(t)
	if _, ok := any(NewStore(nil, "g")).(tenure.Watcher); ok {
		t.Fatal("Store implements tenure.Watcher")
	}
	storetest.Run(t, func(t *testing.T) storetest.Fixture { return storeFixture(t, nil) })
}

// membersFixture returns PGS-800's membershiptest fixture for one case: a fresh schema, every
// instance a Members of a new group with timing T and a poll interval of 100 ms on one recorded
// *sql.DB, as an Observer, with a Settle of five poll intervals. When the case ends, every
// instance leaves, so its goroutines stop. Every recorder the fixture makes is passed to
// onRecorder, when it is set.
func membersFixture(t *testing.T, onRecorder func(*recorder)) membershiptest.Fixture {
	d := newDB(t)
	g := group()
	db, rec := d.open(t)
	if onRecorder != nil {
		onRecorder(rec)
	}
	return membershiptest.Fixture{
		New: func() tenure.Membership {
			m := NewMembers(db, g, WithTiming(T), WithPollInterval(pollInterval))
			t.Cleanup(func() { leaveAtEnd(t, m) })
			return m
		},
		Observer: true,
		Settle:   settle,
	}
}

// leaveAtEnd leaves m when its test ends and checks that its goroutine has stopped.
func leaveAtEnd(t *testing.T, m *Members) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Leave(ctx); err != nil {
		t.Errorf("Leave at the end: %v", err)
	}
	m.mu.Lock()
	running := m.loop != nil
	m.mu.Unlock()
	if running {
		t.Error("the Members' loop runs after Leave")
	}
}

// TestATPGS25MembershipConformance runs the membershiptest conformance suite against Members on
// real PostgreSQL (PGS-800), as an Observer. Only Propagation/Estimate and LeaveAt/Set skip:
// Members implements neither tenure.PropagationEstimator nor tenure.LeaveScheduler. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS25MembershipConformance(t *testing.T) {
	postgresURL(t)
	if _, ok := any(NewMembers(nil, "g")).(tenure.PropagationEstimator); ok {
		t.Fatal("Members implements tenure.PropagationEstimator")
	}
	if _, ok := any(NewMembers(nil, "g")).(tenure.LeaveScheduler); ok {
		t.Fatal("Members implements tenure.LeaveScheduler")
	}
	membershiptest.Run(t, func(t *testing.T, _ []string) membershiptest.Fixture { return membersFixture(t, nil) })
}
