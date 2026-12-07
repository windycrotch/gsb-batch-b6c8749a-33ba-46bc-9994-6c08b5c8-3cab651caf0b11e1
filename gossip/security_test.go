// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// apartFor is how long the tests watch members that must never see each other.
const apartFor = 3 * time.Second

// The keys of the encryption tests.
var (
	key1 = bytes.Repeat([]byte{1}, 16)
	key2 = bytes.Repeat([]byte{2}, 24)
	key3 = bytes.Repeat([]byte{3}, 32)
)

// node is a joined member of a test: its Membership, the channel of its views and its log.
type node struct {
	id   string
	addr string
	m    *gossip.Membership
	ch   <-chan core.View
	rec  *recorder
}

// startNode joins a member called id, bound to addr, with cluster label cluster and keys, through
// seeds, rejoining every 100 ms. It waits for the member's own view.
func startNode(t *testing.T, id, addr, cluster string, keys [][]byte, seeds ...string) *node {
	t.Helper()
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig(seeds...)
	cfg.BindAddr, cfg.Cluster, cfg.SecretKeys, cfg.Logger = addr, cluster, keys, slog.New(rec)
	cfg.RejoinInterval = 100 * time.Millisecond
	n := &node{id: id, addr: addr, m: newMembership(t, cfg), rec: rec}
	mustJoin(t, n.m, member(id))
	n.ch = mustWatch(t, n.m)
	return n
}

// isolated starts a member called id, with cluster label cluster and keys, whose Seeds are its
// own address and the address of seed. Its one join attempt reaches no one it can talk to, so
// it founds a cluster of its own; its rejoin loop then contacts seed every 100 ms.
func isolated(t *testing.T, id, cluster string, keys [][]byte, seed *node) *node {
	t.Helper()
	addr := addrOf(freePort(t))
	return startNode(t, id, addr, cluster, keys, addr, seed.addr)
}

// apart checks, for apartFor, that each view each node delivers and each node's memberlist peers
// list exactly the IDs want gives for it.
func apart(t *testing.T, want map[*node][]string) {
	t.Helper()
	deadline := time.Now().Add(apartFor)
	for {
		for n, ids := range want {
			apartOnce(t, n, ids)
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// apartOnce checks that every view n has delivered since the last check, and n's memberlist
// peers now, list exactly ids.
func apartOnce(t *testing.T, n *node, ids []string) {
	t.Helper()
	for {
		select {
		case v, ok := <-n.ch:
			if !ok {
				return
			}
			if !hasIDs(ids...)(v) {
				t.Fatalf("view of %s: %s, want exactly %v", n.id, describe(v), ids)
			}
		default:
			if got := gossip.Peers(n.m); !slices.Equal(got, ids) {
				t.Fatalf("memberlist peers of %s: %v, want exactly %v", n.id, got, ids)
			}
			return
		}
	}
}

// logged waits until a log line of n contains text.
func logged(t *testing.T, n *node, text string) {
	t.Helper()
	waitLog(t, fmt.Sprintf("%q on %s", text, n.id), func(l string) bool { return strings.Contains(l, text) }, n.rec)
}

// TestATGSP18Encryption checks gossip encryption: members with no key in common, an encrypted and
// an unencrypted member (either way round) never list each other, although they keep trying to
// join; a member with the cluster's key as one of two keys joins it; and rotating the key by
// rolling restarts, through [K1, K2], [K2, K1] and [K2], keeps every live member in every live
// view. The acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATGSP18Encryption(t *testing.T) {
	t.Run("excluded", func(t *testing.T) {
		m0 := startNode(t, "m0", addrOf(freePort(t)), "", [][]byte{key1})
		// No key in common with m0.
		m1 := isolated(t, "m1", "", [][]byte{key2, key3}, m0)
		// Unencrypted, joining through an encrypted member.
		m2 := isolated(t, "m2", "", nil, m0)
		// Encrypted with m0's key, joining through the unencrypted member.
		m3 := isolated(t, "m3", "", [][]byte{key1}, m2)

		// The rejoin loops reach their seeds, which turn them away.
		logged(t, m0, "no installed keys could decrypt the message")
		logged(t, m0, "encryption is configured but remote state is not encrypted")
		logged(t, m2, "remote state is encrypted and encryption is not configured")
		apart(t, map[*node][]string{m0: {"m0"}, m1: {"m1"}, m2: {"m2"}, m3: {"m3"}})

		// A member with m0's key first and another key second joins m0's cluster: it encrypts
		// with m0's key, and m0 never uses the second one.
		m4 := startNode(t, "m4", addrOf(freePort(t)), "", [][]byte{key1, key2}, m0.addr)
		waitView(t, m4.ch, "m0 and m4 on m4", hasIDs("m0", "m4"))
		waitView(t, m0.ch, "m0 and m4 on m0", hasIDs("m0", "m4"))
		apart(t, map[*node][]string{m0: {"m0", "m4"}, m4: {"m0", "m4"}, m1: {"m1"}, m2: {"m2"}, m3: {"m3"}})
	})

	t.Run("rotation", func(t *testing.T) {
		r := newRotation(t, 3, key1)
		for _, keys := range [][][]byte{{key1, key2}, {key2, key1}, {key2}} {
			for i := range r.nodes {
				r.restart(i, keys)
			}
		}
		// Only K2 is left: a member with K1 alone is turned away, and stays out.
		old := isolated(t, "m9", "", [][]byte{key1}, r.nodes[0])
		logged(t, r.nodes[0], "no installed keys could decrypt the message")
		r.apart(old)
		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.errs) > 0 {
			t.Fatalf("during the rotation:\n%s", strings.Join(r.errs, "\n"))
		}
	})
}

// apart checks, for apartFor, that stranger's views and peers list only stranger, and that the
// latest view and the peers of every member of r list exactly r's members.
func (r *rotation) apart(stranger *node) {
	r.t.Helper()
	ids := r.ids()
	deadline := time.Now().Add(apartFor)
	for {
		for _, n := range r.nodes {
			if got := gossip.Peers(n.m); !slices.Equal(got, ids) {
				r.t.Fatalf("memberlist peers of %s: %v, want exactly %v", n.id, got, ids)
			}
			r.mu.Lock()
			v := r.last[n.id]
			r.mu.Unlock()
			if !hasIDs(ids...)(v) {
				r.t.Fatalf("view of %s: %s, want exactly %v", n.id, describe(v), ids)
			}
		}
		apartOnce(r.t, stranger, []string{stranger.id})
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// rotation is a cluster whose members restart one at a time with new keys. A goroutine per member
// reads its views and records every view of a live member that lacks a live member.
type rotation struct {
	t     *testing.T
	addrs []string
	nodes []*node

	mu   sync.Mutex
	live map[string]bool      // members that have joined and not begun to leave
	last map[string]core.View // the latest view of each member
	errs []string
}

// newRotation starts a cluster of n members with keys, each listing every address as a seed,
// and waits until each lists all of them.
func newRotation(t *testing.T, n int, keys ...[]byte) *rotation {
	t.Helper()
	r := &rotation{t: t, live: make(map[string]bool), last: make(map[string]core.View)}
	for range n {
		r.addrs = append(r.addrs, addrOf(freePort(t)))
	}
	r.nodes = make([]*node, n)
	for i := range n {
		r.start(i, keys)
	}
	return r
}

// id returns the ID of member i.
func (r *rotation) id(i int) string { return fmt.Sprintf("m%d", i) }

// ids returns the IDs of all members.
func (r *rotation) ids() []string {
	ids := make([]string, len(r.addrs))
	for i := range ids {
		ids[i] = r.id(i)
	}
	return ids
}

// start joins member i with keys, waits until every member lists every member, and makes i live.
func (r *rotation) start(i int, keys [][]byte) {
	r.t.Helper()
	n := startNode(r.t, r.id(i), r.addrs[i], "", keys, r.addrs...)
	r.nodes[i] = n
	go r.follow(n)
	deadline := time.Now().Add(settle)
	for !r.converged() {
		if time.Now().After(deadline) {
			r.mu.Lock()
			defer r.mu.Unlock()
			var views []string
			for _, id := range r.ids() {
				views = append(views, id+" "+describe(r.last[id]))
			}
			r.t.Fatalf("members not converged within %v after %s joined with %d keys: %s", settle, n.id,
				len(keys), strings.Join(views, ", "))
		}
		time.Sleep(10 * time.Millisecond)
	}
	r.mu.Lock()
	r.live[n.id] = true
	r.mu.Unlock()
}

// converged reports whether the latest view of every started member lists every started member.
func (r *rotation) converged() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	var want []string
	for i, n := range r.nodes {
		if n != nil {
			want = append(want, r.id(i))
		}
	}
	for _, id := range want {
		if !hasIDs(want...)(r.last[id]) {
			return false
		}
	}
	return true
}

// follow reads n's views until its channel closes.
func (r *rotation) follow(n *node) {
	for v := range n.ch {
		r.mu.Lock()
		r.last[n.id] = v
		if r.live[n.id] {
			for id := range r.live {
				if _, ok := find(v, id); !ok {
					r.errs = append(r.errs, fmt.Sprintf("view of live %s %s lacks live %s", n.id, describe(v), id))
				}
			}
		}
		r.mu.Unlock()
	}
}

// restart makes member i leave and join again, at the same address, with keys.
func (r *rotation) restart(i int, keys [][]byte) {
	r.t.Helper()
	n := r.nodes[i]
	r.mu.Lock()
	delete(r.live, n.id)
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	if err := n.m.Leave(ctx); err != nil {
		r.t.Fatalf("Leave of %s = %v", n.id, err)
	}
	r.start(i, keys)
}

// TestATGSP19ClusterLabel checks cluster labels: members with the same label list each other,
// while a member with another label, an unlabeled member joining a labeled one and a labeled
// member joining an unlabeled one never list the others, although they keep trying to join. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATGSP19ClusterLabel(t *testing.T) {
	m, err := gossip.Members(gossip.Config{Cluster: "blue"})
	if err != nil {
		t.Fatal(err)
	}
	if c := gossip.EffectiveConfig(m); c.Label != "blue" || c.SkipInboundLabelCheck {
		t.Fatalf("Label %q, SkipInboundLabelCheck %t; want blue and false", c.Label, c.SkipInboundLabelCheck)
	}

	m0 := startNode(t, "m0", addrOf(freePort(t)), "blue", nil)
	m1 := startNode(t, "m1", addrOf(freePort(t)), "blue", nil, m0.addr)
	waitView(t, m1.ch, "m0 and m1 on m1", hasIDs("m0", "m1"))
	waitView(t, m0.ch, "m0 and m1 on m0", hasIDs("m0", "m1"))

	// Another label.
	m2 := isolated(t, "m2", "green", nil, m0)
	// No label, joining through a labeled member.
	m3 := isolated(t, "m3", "", nil, m0)
	// A label, joining through the unlabeled member.
	m4 := isolated(t, "m4", "blue", nil, m3)

	logged(t, m0, `discarding stream with unacceptable label "green"`)
	logged(t, m0, `discarding stream with unacceptable label ""`)
	logged(t, m3, `discarding stream with unacceptable label "blue"`)
	apart(t, map[*node][]string{
		m0: {"m0", "m1"}, m1: {"m0", "m1"}, m2: {"m2"}, m3: {"m3"}, m4: {"m4"},
	})
}
