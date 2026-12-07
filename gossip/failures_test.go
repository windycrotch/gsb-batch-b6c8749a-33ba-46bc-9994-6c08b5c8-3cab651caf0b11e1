// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// waitLog waits until one of recs holds a line for which match holds. It fails the test when no
// such line comes within settle.
func waitLog(t *testing.T, what string, match func(string) bool, recs ...*recorder) {
	t.Helper()
	deadline := time.Now().Add(settle)
	for {
		for _, rec := range recs {
			if slices.ContainsFunc(rec.lines(), match) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no log line with %s within %v", what, settle)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// drain returns the newest view ch holds without blocking, or last when it holds none.
func drain(ch <-chan core.View, last core.View) core.View {
	for {
		select {
		case v, ok := <-ch:
			if !ok {
				return last
			}
			last = v
		default:
			return last
		}
	}
}

// withAddr returns member(id) with Addr addr.
func withAddr(id, addr string) core.Member {
	m := member(id)
	m.Addr = addr
	return m
}

// hasMember returns a condition: the view lists exactly ids, and id with Addr addr.
func hasMember(id, addr string, ids ...string) func(core.View) bool {
	return func(v core.View) bool {
		m, ok := find(v, id)
		return ok && m.Addr == addr && hasIDs(ids...)(v)
	}
}

// addrOf returns 127.0.0.1:port.
func addrOf(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

// TestATGSP09RejoinMerges checks that the rejoin loop merges two clusters that formed separately,
// and that without it they stay apart.
func TestATGSP09RejoinMerges(t *testing.T) {
	// split returns a and b, each in a cluster of its own: a lists b's address as a seed but
	// joins while b is down, and b lists only its own address. rec records a's log.
	split := func(t *testing.T, rejoin time.Duration) (a *gossip.Membership, aw, bw <-chan core.View, rec *recorder) {
		t.Helper()
		addrA, addrB := addrOf(freePort(t)), addrOf(freePort(t))
		rec = newRecorder(slog.LevelDebug)
		cfg := testConfig(addrA, addrB)
		cfg.BindAddr, cfg.RejoinInterval, cfg.Logger = addrA, rejoin, slog.New(rec)
		a = newMembership(t, cfg)
		mustJoin(t, a, member("m0"))
		cfg = testConfig(addrB)
		cfg.BindAddr, cfg.RejoinInterval = addrB, rejoin
		b := newMembership(t, cfg)
		mustJoin(t, b, member("m1"))
		aw, bw = mustWatch(t, a), mustWatch(t, b)
		if v := latest(t, aw); !hasIDs("m0")(v) {
			t.Fatalf("a's view after Join = %s, want m0 alone", describe(v))
		}
		if v := latest(t, bw); !hasIDs("m1")(v) {
			t.Fatalf("b's view after Join = %s, want m1 alone", describe(v))
		}
		return a, aw, bw, rec
	}

	t.Run("merged", func(t *testing.T) {
		a, aw, bw, rec := split(t, 200*time.Millisecond)
		waitView(t, aw, "m0 and m1 on a", hasIDs("m0", "m1"))
		waitView(t, bw, "m0 and m1 on b", hasIDs("m0", "m1"))
		waitLog(t, "a rejoin at debug", func(l string) bool {
			return strings.HasPrefix(l, "DEBUG gossip: rejoined ") && strings.Contains(l, " contacted=1")
		}, rec)

		// Leave stops the loop: no rejoin is logged once Leave has returned.
		rejoins := func() int {
			n := 0
			for _, l := range rec.lines() {
				if strings.Contains(l, "gossip: rejoin") {
					n++
				}
			}
			return n
		}
		if err := a.Leave(context.Background()); err != nil {
			t.Fatalf("Leave() = %v", err)
		}
		n := rejoins()
		time.Sleep(time.Second)
		if got := rejoins(); got != n {
			t.Errorf("%d rejoins logged after Leave, want none", got-n)
		}
	})

	t.Run("Leave stops the wait", func(t *testing.T) {
		// The loop waits an hour for its first rejoin; Leave does not wait for it.
		a, _, _, _ := split(t, time.Hour)
		left := make(chan error, 1)
		go func() { left <- a.Leave(context.Background()) }()
		select {
		case err := <-left:
			if err != nil {
				t.Errorf("Leave() = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Leave() still waiting for the rejoin loop after 5s")
		}
	})

	t.Run("disabled", func(t *testing.T) {
		_, aw, bw, rec := split(t, -1)
		time.Sleep(3 * time.Second)
		for name, ch := range map[string]<-chan core.View{"a": aw, "b": bw} {
			select {
			case v := <-ch:
				t.Errorf("%s: view %s within 3s without rejoins, want none", name, describe(v))
			default:
			}
		}
		for _, l := range rec.lines() {
			if strings.Contains(l, "rejoin") {
				t.Errorf("log line %q with rejoins disabled", l)
			}
		}
	})
}

// TestATGSP14GracefulLeave checks that a member that leaves drops out of every view at once,
// long before memberlist could suspect it: the other members get its leave message.
func TestATGSP14GracefulLeave(t *testing.T) {
	// Suspecting a member takes 10s or more here.
	slowSuspicion := func(c *memberlist.Config) {
		fastTune(c)
		c.SuspicionMult = 100
	}
	ids := []string{"m0", "m1", "m2"}
	ms := make([]*gossip.Membership, len(ids))
	chs := make([]<-chan core.View, len(ids))
	recB := newRecorder(slog.LevelDebug)
	for i, id := range ids {
		cfg := testConfig()
		if i > 0 {
			cfg.Seeds = []string{ms[0].GossipAddr()}
		}
		cfg.Tune = slowSuspicion
		if id == "m1" {
			cfg.Logger = slog.New(recB)
		}
		ms[i] = newMembership(t, cfg)
		mustJoin(t, ms[i], member(id))
		chs[i] = mustWatch(t, ms[i])
	}
	for i, ch := range chs {
		waitView(t, ch, "all three on "+ids[i], hasIDs(ids...))
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	if err := ms[1].Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	for _, i := range []int{0, 2} {
		waitView(t, chs[i], "m1 gone from "+ids[i], hasIDs("m0", "m2"))
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("m1 left the views after %v, want well under the 10s memberlist takes to suspect it", d)
	}
	for _, l := range recB.lines() {
		if strings.Contains(l, "leave not broadcast") {
			t.Errorf("leaving member logged %q", l)
		}
	}
	last, _ := waitClosed(t, chs[1])
	if !hasIDs("m0", "m2")(last) {
		t.Errorf("leaving member's last view = %s, want m0 and m2", describe(last))
	}
}

// TestATGSP15CrashSuspicion checks a crash: the crashed member stays listed while memberlist
// suspects it, leaves every view once memberlist declares it dead, and a new process with the
// same ID, at another address and with other data, is listed again.
func TestATGSP15CrashSuspicion(t *testing.T) {
	// Suspicion lasts 1s to 6s here, long enough to look at the views meanwhile.
	tune := func(c *memberlist.Config) {
		fastTune(c)
		c.SuspicionMult = 10
	}
	ids := []string{"m0", "m1", "m2"}
	ms := make([]*gossip.Membership, len(ids))
	chs := make([]<-chan core.View, len(ids))
	recs := make([]*recorder, len(ids))
	for i, id := range ids {
		cfg := testConfig()
		if i > 0 {
			cfg.Seeds = []string{ms[0].GossipAddr()}
		}
		cfg.Tune = tune
		recs[i] = newRecorder(slog.LevelDebug)
		cfg.Logger = slog.New(recs[i])
		ms[i] = newMembership(t, cfg)
		mustJoin(t, ms[i], member(id))
		chs[i] = mustWatch(t, ms[i])
	}
	last := make([]core.View, 2)
	for i := range last {
		last[i] = waitView(t, chs[i], "all three on "+ids[i], hasIDs(ids...))
	}

	crash := time.Now()
	gossip.Crash(ms[2])
	// One of the others probes m2 and suspects it; m2 is still listed everywhere.
	waitLog(t, "m0 or m1 suspecting m2", func(l string) bool {
		return strings.Contains(l, "Suspect m2 has failed")
	}, recs[0], recs[1])
	for i := range last {
		last[i] = drain(chs[i], last[i])
		if !hasIDs(ids...)(last[i]) {
			t.Errorf("%s's view while m2 is suspect = %s, want all three", ids[i], describe(last[i]))
		}
	}

	// Declared dead: dropped from every view within 15s of the crash.
	for i := range last {
		last[i] = waitView(t, chs[i], "m2 dropped on "+ids[i], hasIDs("m0", "m1"))
	}
	if d := time.Since(crash); d > 15*time.Second {
		t.Errorf("m2 left the views %v after the crash, want within 15s", d)
	}

	// A new process with the same ID, at a new address with other data, is listed again.
	cfg := testConfig(ms[0].GossipAddr())
	cfg.Tune = tune
	again := newMembership(t, cfg)
	mustJoin(t, again, withAddr("m2", "new"))
	for i := range last {
		waitView(t, chs[i], "the new m2 on "+ids[i], hasMember("m2", "new", ids...))
	}
	waitView(t, mustWatch(t, again), "all three on the new m2", hasMember("m2", "new", ids...))
}

// TestATGSP16RestartAfterLeave checks that a member that left and restarts at the same address,
// with other data, is listed again with that data.
func TestATGSP16RestartAfterLeave(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	aw := mustWatch(t, a)
	cfg := testConfig(a.GossipAddr())
	cfg.BindAddr = addrOf(freePort(t))
	b := newMembership(t, cfg)
	mustJoin(t, b, withAddr("m1", "first"))
	waitView(t, aw, "m1 on a", hasMember("m1", "first", "m0", "m1"))

	if err := b.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	waitView(t, aw, "m1 gone from a", hasIDs("m0"))

	// The same ID and address, a new process.
	restarted := newMembership(t, cfg)
	mustJoin(t, restarted, withAddr("m1", "restarted"))
	waitView(t, aw, "the restarted m1 on a", hasMember("m1", "restarted", "m0", "m1"))
	waitView(t, mustWatch(t, restarted), "m0 and m1 on the restarted m1", hasMember("m1", "restarted", "m0", "m1"))
}

// TestATGSP17ForeignNodes checks that nodes of other processes whose data does not decode, or
// whose name is not a valid member ID, are never peers and never listed.
func TestATGSP17ForeignNodes(t *testing.T) {
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig()
	cfg.Logger = slog.New(rec)
	a := newMembership(t, cfg)
	mustJoin(t, a, member("m0"))
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	aw, bw := mustWatch(t, a), mustWatch(t, b)
	waitView(t, aw, "m0 and m1 on a", hasIDs("m0", "m1"))
	waitView(t, bw, "m0 and m1 on b", hasIDs("m0", "m1"))

	newRawNode(t, "x", a.GossipAddr(), []byte{0, 0})
	newRawNode(t, "a/b", a.GossipAddr(), gossip.EncodeMember(member("a/b")))
	for _, name := range []string{"x", "a/b"} {
		waitLog(t, "a rejecting "+name, func(l string) bool {
			return strings.HasPrefix(l, "WARN ignoring alive message for '"+name+"': ")
		}, rec)
	}

	// A member joining afterwards converges with the others; no view ever lists a foreign node.
	c := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, c, member("m2"))
	ids := []string{"m0", "m1", "m2"}
	onlyMembers := func(v core.View) bool {
		if _, ok := find(v, "x"); ok {
			t.Fatalf("view %s lists x", describe(v))
		}
		if _, ok := find(v, "a/b"); ok {
			t.Fatalf("view %s lists a/b", describe(v))
		}
		return hasIDs(ids...)(v)
	}
	for name, ch := range map[string]<-chan core.View{"a": aw, "b": bw, "c": mustWatch(t, c)} {
		waitView(t, ch, "the three members on "+name, onlyMembers)
	}
	for name, m := range map[string]*gossip.Membership{"a": a, "b": b, "c": c} {
		if peers := gossip.Peers(m); !slices.Equal(peers, ids) {
			t.Errorf("%s's memberlist counts %v as peers, want %v", name, peers, ids)
		}
	}
}

// TestATGSP24NameConflict checks that a process joining with the ID of a live member from another
// address is logged at error level and changes no view.
func TestATGSP24NameConflict(t *testing.T) {
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig()
	cfg.Logger = slog.New(rec)
	a := newMembership(t, cfg)
	mustJoin(t, a, member("m0"))
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, withAddr("m1", "original"))
	aw, bw := mustWatch(t, a), mustWatch(t, b)
	views := []core.View{
		waitView(t, aw, "m0 and m1 on a", hasMember("m1", "original", "m0", "m1")),
		waitView(t, bw, "m0 and m1 on b", hasMember("m1", "original", "m0", "m1")),
	}

	impostor := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, impostor, withAddr("m1", "impostor"))
	want := "ERROR gossip: name conflict component=gossip name=m1 existing=" + b.GossipAddr() +
		" other=" + impostor.GossipAddr()
	waitLog(t, "the name conflict", func(l string) bool { return l == want }, rec)

	// The views keep the original m1.
	for i, ch := range []<-chan core.View{aw, bw} {
		v := drain(ch, views[i])
		if !hasMember("m1", "original", "m0", "m1")(v) {
			m1, _ := find(v, "m1")
			t.Errorf("view %s lists m1 with Addr %q after the conflict, want %q", describe(v), m1.Addr, "original")
		}
	}
}
