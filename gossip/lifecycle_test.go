// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// TestOwnAddressForms checks each form of a seed that is the member's own address when gossip
// listens on every address: a loopback address with the bound port, the advertised address, a
// seed with a node name, and a seed without a port. Join founds a cluster without contacting it.
func TestOwnAddressForms(t *testing.T) {
	for _, form := range []string{"loopback", "advertised", "named", "portless"} {
		t.Run(form, func(t *testing.T) {
			bind, adv := freePort(t), freePort(t)
			seed := map[string]string{
				"loopback":   net.JoinHostPort("127.0.0.2", strconv.Itoa(bind)),
				"advertised": net.JoinHostPort("127.0.0.1", strconv.Itoa(adv)),
				"named":      "m0/" + net.JoinHostPort("127.0.0.1", strconv.Itoa(bind)),
				"portless":   "127.0.0.1",
			}[form]
			rec := newRecorder(slog.LevelDebug)
			cfg := testConfig(seed)
			cfg.BindAddr = net.JoinHostPort("0.0.0.0", strconv.Itoa(bind))
			cfg.AdvertiseAddr = net.JoinHostPort("127.0.0.1", strconv.Itoa(adv))
			cfg.Logger = slog.New(rec)
			a := newMembership(t, cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := a.Join(ctx, member("m0")); err != nil {
				t.Fatalf("Join(Seeds %q) = %v, want a new cluster", seed, err)
			}
			for _, l := range rec.lines() {
				if strings.Contains(l, "failed to join") || strings.Contains(l, "push/pull") || strings.Contains(l, "Stream connection") {
					t.Errorf("Seeds %q: contacted a seed: %s", seed, l)
				}
			}
		})
	}
}

// TestMembersCopiesSeeds checks that Members keeps its own Seeds: changing the caller's slice
// afterwards changes nothing.
func TestMembersCopiesSeeds(t *testing.T) {
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	cfg := testConfig(a.GossipAddr())
	b := newMembership(t, cfg)
	cfg.Seeds[0] = net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Join(ctx, member("m1")); err != nil {
		t.Fatalf("Join() after the caller changed Seeds = %v", err)
	}
	waitView(t, mustWatch(t, b), "m0 and m1", hasIDs("m0", "m1"))
}

// TestFailedJoinReleasesPort checks that a failed Join stops gossip: its port is free again and
// GossipAddr is "".
func TestFailedJoinReleasesPort(t *testing.T) {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	cfg := testConfig(net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t))))
	cfg.BindAddr = addr
	a := newMembership(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := a.Join(ctx, member("m0")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Join() = %v, want an error wrapping context.DeadlineExceeded", err)
	}
	if got := a.GossipAddr(); got != "" {
		t.Errorf("GossipAddr() = %q after a failed Join, want \"\"", got)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("after a failed Join, listen tcp %s: %v", addr, err)
	}
	_ = l.Close()
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatalf("after a failed Join, listen udp %s: %v", addr, err)
	}
	_ = pc.Close()
}

// TestStaleRunEvents checks that events of a failed Join's memberlist change nothing: a join
// that ctx interrupted completes in the background, after Join has returned, and reports the
// members it reached.
func TestStaleRunEvents(t *testing.T) {
	b := newMembership(t, testConfig())
	mustJoin(t, b, member("m1"))
	bw := mustWatch(t, b)

	// A seed that forwards connections to b after a delay longer than Join's context.
	p := newSlowProxy(t, b.GossipAddr(), 400*time.Millisecond)
	a := newMembership(t, testConfig(p.addr))
	aw := mustWatch(t, a)
	latest(t, aw) // the Version-1 view
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := a.Join(ctx, member("m0")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Join() = %v, want an error wrapping context.DeadlineExceeded", err)
	}
	// The interrupted join reaches b, and a's stopped memberlist merges b's state.
	waitView(t, bw, "m0 on b", hasIDs("m0", "m1"))
	p.waitDone(t)
	time.Sleep(200 * time.Millisecond)
	select {
	case v := <-aw:
		t.Errorf("view %s after a failed Join, want none", describe(v))
	default:
	}
	if got := a.GossipAddr(); got != "" {
		t.Errorf("GossipAddr() = %q after a failed Join, want \"\"", got)
	}
}

// slowProxy forwards TCP connections to a target after a delay.
type slowProxy struct {
	addr string
	done atomic.Int32 // connections forwarded and closed
}

// newSlowProxy returns a proxy listening on a port of 127.0.0.1, closed when the test ends.
func newSlowProxy(t *testing.T, target string, delay time.Duration) *slowProxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &slowProxy{addr: l.Addr().String()}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = l.Close()
		wg.Wait()
	})
	wg.Go(func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer in.Close() //nolint:errcheck // closing a test connection
				time.Sleep(delay)
				out, err := net.Dial("tcp", target)
				if err != nil {
					return
				}
				defer out.Close() //nolint:errcheck // closing a test connection
				go func() { _, _ = io.Copy(out, in) }()
				_, _ = io.Copy(in, out)
				p.done.Add(1)
			})
		}
	})
	return p
}

// waitDone waits until the proxy has forwarded one connection to its end.
func (p *slowProxy) waitDone(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(settle)
	for p.done.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("proxy forwarded no connection within %v", settle)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestViewVersions checks when a view gets a new Version: on each change of a member's data
// (Meta, Draining, Addr), and not when its metadata changes without a change of data (a trailing
// byte a later version may add). A member whose data does not decode, or is not a valid member,
// leaves the view until it is again. The other member is a bare memberlist node, so its metadata can change.
func TestViewVersions(t *testing.T) {
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	w := mustWatch(t, a)
	latest(t, w)

	raw := newRawNode(t, "m1", a.GossipAddr(), gossip.EncodeMember(member("m1")))
	v := waitView(t, w, "m0 and m1", hasIDs("m0", "m1"))

	// next sets m1's metadata and returns the next view, which must come with the next Version.
	next := func(what string, meta []byte, cond func(core.View) bool) {
		t.Helper()
		raw.set(t, meta)
		got := waitView(t, w, what, cond)
		if got.Version != v.Version+1 {
			t.Errorf("%s: view %s with Version %d, want %d", what, describe(got), got.Version, v.Version+1)
		}
		v = got
	}
	m1 := member("m1")
	m1.Meta = map[string]string{"zone": "z-other"}
	next("m1 with a new Meta", gossip.EncodeMember(m1), func(v core.View) bool {
		got, _ := find(v, "m1")
		return got.Meta["zone"] == "z-other"
	})
	m1.Draining = true
	next("m1 draining", gossip.EncodeMember(m1), func(v core.View) bool {
		got, _ := find(v, "m1")
		return got.Draining
	})
	// A trailing byte changes the metadata but not the data: no view. The next change must then
	// come with the next Version.
	raw.set(t, append(gossip.EncodeMember(m1), 0x2a))
	m1.Addr = "10.0.0.9:7000"
	next("m1 at a new Addr", gossip.EncodeMember(m1), func(v core.View) bool {
		got, _ := find(v, "m1")
		return got.Addr == "10.0.0.9:7000"
	})
	// Data that does not decode: m1 leaves the views, though memberlist still counts it as alive.
	// Further data that is no member, here a LeaveAt not after JoinAt, makes no view. m1 comes
	// back with the data it had before.
	before := gossip.EncodeMember(m1)
	next("m1 out with data that does not decode", []byte{0}, hasIDs("m0"))
	if peers := gossip.Peers(a); !slices.Equal(peers, []string{"m0", "m1"}) {
		t.Errorf("a's memberlist counts %v as peers, want m0 and m1", peers)
	}
	invalid := m1
	invalid.JoinAt = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	invalid.LeaveAt = invalid.JoinAt
	raw.set(t, gossip.EncodeMember(invalid))
	next("m1 back", before, hasIDs("m0", "m1"))
	// A member whose data decodes but fails validation leaves the views as well.
	next("m1 out with invalid data", gossip.EncodeMember(invalid), hasIDs("m0"))
	next("m1 back again", before, hasIDs("m0", "m1"))
}

// rawNode is a bare memberlist node whose metadata a test sets.
type rawNode struct {
	list *memberlist.Memberlist
	mu   sync.Mutex
	meta []byte
}

// newRawNode starts a memberlist node named name with metadata meta, joined through seed, and
// shuts it down when the test ends.
func newRawNode(t *testing.T, name, seed string, meta []byte) *rawNode {
	t.Helper()
	n := &rawNode{meta: meta}
	c := memberlist.DefaultLocalConfig()
	fastTune(c)
	c.Name = name
	c.BindAddr = "127.0.0.1"
	c.BindPort = 0
	c.Delegate = n
	c.Logger = log.New(io.Discard, "", 0)
	list, err := memberlist.Create(c)
	if err != nil {
		t.Fatal(err)
	}
	n.list = list
	t.Cleanup(func() { _ = list.Shutdown() })
	if _, err := list.Join([]string{seed}); err != nil {
		t.Fatalf("raw node %s: Join(%s) = %v", name, seed, err)
	}
	return n
}

// set changes the node's metadata and gossips it.
func (n *rawNode) set(t *testing.T, meta []byte) {
	t.Helper()
	n.mu.Lock()
	n.meta = meta
	n.mu.Unlock()
	if err := n.list.UpdateNode(settle); err != nil {
		t.Fatalf("raw node: UpdateNode() = %v", err)
	}
}

func (n *rawNode) NodeMeta(int) []byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.meta)
}
func (n *rawNode) NotifyMsg([]byte)                {}
func (n *rawNode) GetBroadcasts(int, int) [][]byte { return nil }
func (n *rawNode) LocalState(bool) []byte          { return nil }
func (n *rawNode) MergeRemoteState([]byte, bool)   {}

// TestInvalidNodeLeftOut checks that a node whose ID is not a valid member ID is left out of the
// views, though its metadata decodes: memberlist rejects it and records why.
func TestInvalidNodeLeftOut(t *testing.T) {
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig()
	cfg.Logger = slog.New(rec)
	a := newMembership(t, cfg)
	mustJoin(t, a, member("m0"))
	w := mustWatch(t, a)
	newRawNode(t, "a/b", a.GossipAddr(), gossip.EncodeMember(member("m1")))
	deadline := time.Now().Add(settle)
	for !slices.ContainsFunc(rec.lines(), func(l string) bool {
		return strings.HasPrefix(l, "WARN ignoring alive message for 'a/b': core: invalid member: ")
	}) {
		if time.Now().After(deadline) {
			t.Fatalf("no record of a/b left out within %v; records %q", settle, rec.lines())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if v := latest(t, w); !hasIDs("m0")(v) {
		t.Errorf("view %s, want m0 alone", describe(v))
	}
}
