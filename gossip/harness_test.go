// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// settle bounds every wait for gossip to converge. Convergence takes well under a second with
// fastTune; the bound is generous for loaded CI runners under the race detector.
const settle = 20 * time.Second

// fastTune applies the fast test timings (GSP §10) to the Local profile.
func fastTune(c *memberlist.Config) {
	c.ProbeInterval = 100 * time.Millisecond
	c.ProbeTimeout = 50 * time.Millisecond
	c.GossipInterval = 20 * time.Millisecond
	c.SuspicionMult = 2
	c.PushPullInterval = 500 * time.Millisecond
	c.GossipToTheDeadTime = 500 * time.Millisecond
	c.TCPTimeout = 500 * time.Millisecond
	c.DeadNodeReclaimTime = 100 * time.Millisecond
}

// testConfig returns a Config for tests: a port of 127.0.0.1 that memberlist picks, the Local
// profile with the fast timings, retries every 50 ms and no rejoins.
func testConfig(seeds ...string) gossip.Config {
	return gossip.Config{
		BindAddr:       "127.0.0.1:0",
		Seeds:          seeds,
		Profile:        gossip.Local,
		RetryInterval:  50 * time.Millisecond,
		RejoinInterval: -1,
		Tune:           fastTune,
	}
}

// newMembership returns a Membership of cfg that leaves when the test ends.
func newMembership(t *testing.T, cfg gossip.Config) *gossip.Membership {
	t.Helper()
	m, err := gossip.Members(cfg)
	if err != nil {
		t.Fatalf("Members() = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := m.Leave(ctx); err != nil {
			t.Errorf("cleanup: Leave() = %v", err)
		}
	})
	return m
}

// member returns the test member with the given ID.
func member(id string) core.Member {
	return core.Member{ID: id, Addr: "10.0.0.1:7000", Meta: map[string]string{"zone": "z-" + id}, Slot: -1}
}

// mustJoin joins m as self, failing the test on an error.
func mustJoin(t *testing.T, m *gossip.Membership, self core.Member) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	if err := m.Join(ctx, self); err != nil {
		t.Fatalf("Join(%s) = %v", self.ID, err)
	}
}

// mustWatch returns a channel of m's views, closed when the test ends.
func mustWatch(t *testing.T, m *gossip.Membership) <-chan core.View {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ch, err := m.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch() = %v", err)
	}
	return ch
}

// waitView receives views from ch until cond holds and returns that view. It fails the test
// when ch closes or no such view comes within settle. Every view it receives must be well
// formed: members sorted by ID, Versions growing.
func waitView(t *testing.T, ch <-chan core.View, what string, cond func(core.View) bool) core.View {
	t.Helper()
	timer := time.NewTimer(settle)
	defer timer.Stop()
	var last core.View
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed while waiting for %s; last view %s", what, describe(last))
			}
			if err := v.Validate(); err != nil {
				t.Fatalf("view %s: %v", describe(v), err)
			}
			if v.Version <= last.Version {
				t.Fatalf("view %s after version %d", describe(v), last.Version)
			}
			last = v
			if cond(v) {
				return v
			}
		case <-timer.C:
			t.Fatalf("no view with %s within %v; last view %s", what, settle, describe(last))
		}
	}
}

// hasIDs returns a condition: the view lists exactly ids.
func hasIDs(ids ...string) func(core.View) bool {
	return func(v core.View) bool { return slices.Equal(viewIDs(v), ids) }
}

// viewIDs returns the IDs of v's members.
func viewIDs(v core.View) []string {
	ids := make([]string, len(v.Members))
	for i, m := range v.Members {
		ids[i] = m.ID
	}
	return ids
}

// find returns the member of v with id.
func find(v core.View, id string) (core.Member, bool) {
	for _, m := range v.Members {
		if m.ID == id {
			return m, true
		}
	}
	return core.Member{}, false
}

// describe formats v for failure messages.
func describe(v core.View) string {
	return fmt.Sprintf("{Version %d, Members [%s]}", v.Version, strings.Join(viewIDs(v), " "))
}

// latest returns the view ch holds, or fails the test when it holds none.
func latest(t *testing.T, ch <-chan core.View) core.View {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("channel closed, want a view")
		}
		return v
	default:
		t.Fatal("no view buffered")
		return core.View{}
	}
}

// waitClosed fails the test unless ch is closed within settle, after any views it holds. It
// returns the last view received before the close.
func waitClosed(t *testing.T, ch <-chan core.View) (last core.View, n int) {
	t.Helper()
	timer := time.NewTimer(settle)
	defer timer.Stop()
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				return last, n
			}
			last, n = v, n+1
		case <-timer.C:
			t.Fatalf("channel not closed within %v", settle)
		}
	}
}
