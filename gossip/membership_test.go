// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// TestATGSP04SizeLimit checks Join's size limit: an encoded member with 10 bytes of room for a
// later LeaveAt must fit in 512 bytes, so a Meta value of 494 bytes joins and one of 495 fails.
// The largest member then takes a LeaveAt of 10 bytes and Draining.
func TestATGSP04SizeLimit(t *testing.T) {
	a := newMembership(t, testConfig())
	big := core.Member{ID: "m0", Meta: map[string]string{"k": strings.Repeat("v", 495)}}
	err := a.Join(context.Background(), big)
	const want = "gossip: member data too large: 513 bytes including room for LeaveAt, limit 512"
	if err == nil || err.Error() != want || !errors.Is(err, gossip.ErrMemberTooLarge) {
		t.Fatalf("Join(495-byte value) = %v, want %q wrapping ErrMemberTooLarge", err, want)
	}
	if addr := a.GossipAddr(); addr != "" {
		t.Errorf("GossipAddr() = %q after a refused Join, want \"\"", addr)
	}

	// The LeaveAt of the member joining does not count: its room is reserved anyway.
	leaveAt := time.Date(2030, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	fits := core.Member{ID: "m0", Meta: map[string]string{"k": strings.Repeat("v", 494)}, LeaveAt: leaveAt}
	mustJoin(t, a, fits)

	// The largest member reaches another member intact.
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	bw := mustWatch(t, b)
	v := waitView(t, bw, "m0 and m1", hasIDs("m0", "m1"))
	got, _ := find(v, "m0")
	if got.Meta["k"] != fits.Meta["k"] || !got.LeaveAt.Equal(leaveAt) {
		t.Errorf("m0 on b: Meta value of %d bytes, LeaveAt %v; want 494 bytes and %v", len(got.Meta["k"]), got.LeaveAt, leaveAt)
	}

	// The room kept at Join takes the longest LeaveAt, whose varint has 10 bytes, and Draining,
	// a flag bit: the member then encodes to exactly MaxMemberData bytes.
	far := time.UnixMilli(math.MaxInt64).UTC()
	full := fits
	full.LeaveAt, full.Draining = far, true
	if n := len(gossip.EncodeMember(full)); n != gossip.MaxMemberData {
		t.Fatalf("largest member with the longest LeaveAt encodes to %d bytes, want %d", n, gossip.MaxMemberData)
	}
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()
	if err := a.LeaveAt(ctx, far); err != nil {
		t.Fatalf("LeaveAt(%v) = %v", far, err)
	}
	if err := a.SetDraining(ctx, true); err != nil {
		t.Fatalf("SetDraining(true) = %v", err)
	}
	v = waitView(t, bw, "m0 draining with the longest LeaveAt", func(v core.View) bool {
		m0, _ := find(v, "m0")
		return m0.Draining && m0.LeaveAt.Equal(far)
	})
	if got, _ := find(v, "m0"); got.Meta["k"] != fits.Meta["k"] {
		t.Errorf("m0 on b: Meta value of %d bytes after the changes, want 494", len(got.Meta["k"]))
	}
}

// TestATGSP05JoinRules checks Join's checks and their order, the record it gossips and its copy
// of Meta.
func TestATGSP05JoinRules(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	// Valid as given, but not once both times are truncated to milliseconds.
	sameMilli := core.Member{ID: "m0", JoinAt: t0.Add(200 * time.Microsecond), LeaveAt: t0.Add(700 * time.Microsecond)}
	tooLarge := core.Member{ID: "m0", Meta: map[string]string{"k": strings.Repeat("v", 600)}}
	invalidLarge := tooLarge
	invalidLarge.ID = "a/b"
	sameMilliLarge := sameMilli
	sameMilliLarge.Meta = tooLarge.Meta

	a := newMembership(t, testConfig())
	checks := []struct {
		name    string
		self    core.Member
		want    string
		invalid bool
	}{
		{"empty ID", core.Member{}, "gossip: core: invalid member: empty ID", true},
		{"slot", core.Member{ID: "m0", Slot: -2}, `gossip: core: invalid member "m0": Slot -2 is below -1`, true},
		{"invalid before too large", invalidLarge, `gossip: core: invalid member: ID "a/b" contains '/'`, true},
		{"truncated times", sameMilli, `gossip: core: invalid member "m0": LeaveAt is not after JoinAt`, true},
		{"truncated times before too large", sameMilliLarge, `gossip: core: invalid member "m0": LeaveAt is not after JoinAt`, true},
		{"too large", tooLarge, "gossip: member data too large: 618 bytes including room for LeaveAt, limit 512", false},
	}
	for _, c := range checks {
		err := a.Join(ctx, c.self)
		if err == nil || err.Error() != c.want || errors.Is(err, core.ErrInvalidMember) != c.invalid {
			t.Errorf("%s: Join() = %v, want %q (wraps core.ErrInvalidMember: %v)", c.name, err, c.want, c.invalid)
		}
	}
	w := mustWatch(t, a)
	if v := latest(t, w); v.Version != 1 || len(v.Members) != 0 {
		t.Fatalf("view after refused Joins = %s, want the empty view with Version 1", describe(v))
	}

	// Join carries JoinAt and LeaveAt truncated to milliseconds, in UTC, and Slot -1.
	east := time.FixedZone("east", 3*3600)
	self := core.Member{
		ID:      "m0",
		Addr:    "10.0.0.1:7000",
		Meta:    map[string]string{"zone": "z0"},
		Slot:    4,
		JoinAt:  time.Date(2030, 1, 1, 3, 0, 0, 123_456_789, east),
		LeaveAt: time.Date(2030, 1, 2, 3, 0, 0, 999_999_999, east),
	}
	mustJoin(t, a, self)
	if addr := a.GossipAddr(); !strings.HasPrefix(addr, "127.0.0.1:") || strings.HasSuffix(addr, ":0") {
		t.Errorf("GossipAddr() = %q after Join, want 127.0.0.1 and the port memberlist picked", addr)
	}
	// Join returns once the member is in the view.
	v := latest(t, w)
	got, ok := find(v, "m0")
	if !ok || v.Version < 2 {
		t.Fatalf("view right after Join = %s, want Version 2 or more with m0", describe(v))
	}
	wantJoin := time.Date(2030, 1, 1, 0, 0, 0, 123_000_000, time.UTC)
	wantLeave := time.Date(2030, 1, 2, 0, 0, 0, 999_000_000, time.UTC)
	if got.Addr != self.Addr || got.Meta["zone"] != "z0" || len(got.Meta) != 1 || got.Slot != -1 ||
		!got.JoinAt.Equal(wantJoin) || got.JoinAt.Location() != time.UTC ||
		!got.LeaveAt.Equal(wantLeave) || got.LeaveAt.Location() != time.UTC {
		t.Errorf("m0 in the view = %+v, want Addr, Meta, Slot -1 and times %v, %v in UTC", got, wantJoin, wantLeave)
	}

	// The Membership keeps its own Meta: changing the caller's map or a view's map changes no
	// later view.
	self.Meta["zone"] = "changed"
	got.Meta["zone"] = "changed too"
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	v = waitView(t, w, "m0 and m1", hasIDs("m0", "m1"))
	if m0, _ := find(v, "m0"); m0.Meta["zone"] != "z0" {
		t.Errorf("m0's Meta after edits = %v, want zone z0", m0.Meta)
	}

	// A second Join fails, after the validity check.
	if err := a.Join(ctx, member("m9")); err == nil || err.Error() != "gossip: already joined" {
		t.Errorf("second Join() = %v, want gossip: already joined", err)
	}
	if err := a.Join(ctx, core.Member{}); !errors.Is(err, core.ErrInvalidMember) {
		t.Errorf("second Join(invalid) = %v, want the validity error first", err)
	}

	// After Leave, Join returns ErrClosed before any other check.
	if err := a.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	for _, self := range []core.Member{member("m0"), {}, tooLarge} {
		if err := a.Join(ctx, self); !errors.Is(err, tenure.ErrClosed) {
			t.Errorf("Join(%q) after Leave = %v, want tenure.ErrClosed", self.ID, err)
		}
	}
}

// TestATGSP06Converge joins five members through the first one's address: each sees the empty
// Version-1 view before Join and itself right after it, and every view converges on all five
// in ID order.
func TestATGSP06Converge(t *testing.T) {
	ids := []string{"m0", "m1", "m2", "m3", "m4"}
	ms := make([]*gossip.Membership, len(ids))
	chs := make([]<-chan core.View, len(ids))
	seen := make([]core.View, len(ids)) // the latest view read from each channel
	// Join in an order other than the IDs' to see the views sort.
	for _, i := range []int{2, 0, 4, 1, 3} {
		cfg := testConfig()
		if ms[2] != nil {
			cfg.Seeds = []string{ms[2].GossipAddr()}
		}
		ms[i] = newMembership(t, cfg)
		chs[i] = mustWatch(t, ms[i])
		if v := latest(t, chs[i]); v.Version != 1 || v.Members != nil || v.Slots != 0 {
			t.Fatalf("%s before Join: view %s, want the empty view with Version 1", ids[i], describe(v))
		}
		mustJoin(t, ms[i], member(ids[i]))
		v := latest(t, chs[i])
		if _, ok := find(v, ids[i]); !ok || v.Version < 2 {
			t.Fatalf("%s right after Join: view %s, want Version 2 or more with itself", ids[i], describe(v))
		}
		seen[i] = v
	}
	for i, ch := range chs {
		v := seen[i]
		if !hasIDs(ids...)(v) {
			v = waitView(t, ch, "all five", hasIDs(ids...))
		}
		for _, id := range ids {
			if got, _ := find(v, id); !sameMember(got, member(id)) {
				t.Errorf("view of %s lists %+v, want %+v", ids[i], got, member(id))
			}
		}
		if v.Slots != 0 || v.SlotHolders != nil {
			t.Errorf("view of %s has Slots %d, SlotHolders %v; want none", ids[i], v.Slots, v.SlotHolders)
		}
	}
}

// TestATGSP07SeedRetry checks that Join retries unreachable seeds every RetryInterval until ctx
// ends, then fails with the context's error and can be called again.
func TestATGSP07SeedRetry(t *testing.T) {
	port := freePort(t)
	seed := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig(seed)
	cfg.Logger = slog.New(rec)
	a := newMembership(t, cfg)
	w := mustWatch(t, a)
	latest(t, w) // the Version-1 view

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := a.Join(ctx, member("m0"))
	const prefix = "gossip: join: no seed reachable: context deadline exceeded; last error: "
	if err == nil || !strings.HasPrefix(err.Error(), prefix) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Join() = %v, want %q... wrapping context.DeadlineExceeded", err, prefix)
	}
	// The last error is memberlist's, on one line.
	if text := err.Error(); !strings.HasPrefix(text, prefix+"failed to join "+seed+": ") || strings.Contains(text, "\n") {
		t.Errorf("Join() = %q, want the last error on one line: %q...", text, prefix+"failed to join "+seed+": ")
	}
	if n := attempts(rec, seed); n < 2 || n > 11 {
		t.Errorf("%d join attempts in 500ms with RetryInterval 50ms, want 2 to 11", n)
	}
	if addr := a.GossipAddr(); addr != "" {
		t.Errorf("GossipAddr() = %q after a failed Join, want \"\"", addr)
	}
	select {
	case v := <-w:
		t.Errorf("view %s after a failed Join, want none", describe(v))
	default:
	}

	// Join again; it succeeds once a member listens at the seed.
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), settle)
		defer cancel()
		done <- a.Join(ctx, member("m0"))
	}()
	before := attempts(rec, seed)
	deadline := time.Now().Add(settle)
	for attempts(rec, seed) < before+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	scfg := testConfig()
	scfg.BindAddr = seed
	b := newMembership(t, scfg)
	mustJoin(t, b, member("m1"))
	if err := <-done; err != nil {
		t.Fatalf("Join() once the seed listens = %v", err)
	}
	waitView(t, w, "m0 and m1 on m0", hasIDs("m0", "m1"))
	waitView(t, mustWatch(t, b), "m0 and m1 on m1", hasIDs("m0", "m1"))
}

// attempts returns how many times memberlist logged a failed join through addr.
func attempts(rec *recorder, addr string) int {
	n := 0
	for _, l := range rec.lines() {
		if strings.HasPrefix(l, "DEBUG failed to join "+addr+":") {
			n++
		}
	}
	return n
}

// TestATGSP08OwnAddressSeed checks that a member never contacts its own address: with only its
// own address as a seed it founds a cluster, and with its own address among unreachable seeds one
// attempt founds a cluster instead of failing.
func TestATGSP08OwnAddressSeed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), settle)
	defer cancel()

	// Only its own address, with and without the port.
	port := freePort(t)
	own := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	rec := newRecorder(slog.LevelDebug)
	cfg := testConfig(own, "127.0.0.1")
	cfg.BindAddr = own
	cfg.Logger = slog.New(rec)
	a := newMembership(t, cfg)
	if err := a.Join(ctx, member("m0")); err != nil {
		t.Fatalf("Join(seeds = own address) = %v", err)
	}
	if a.GossipAddr() != own {
		t.Errorf("GossipAddr() = %q, want %q", a.GossipAddr(), own)
	}
	for _, l := range rec.lines() {
		if strings.Contains(l, "failed to join") || strings.Contains(l, "push/pull") || strings.Contains(l, "Stream connection") {
			t.Errorf("contacted a seed: %s", l)
		}
	}

	// Its own address and an unreachable seed: one attempt, then a new cluster.
	port = freePort(t)
	own = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	unreachable := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	rec = newRecorder(slog.LevelDebug)
	cfg = testConfig(unreachable, own)
	cfg.BindAddr = own
	cfg.RetryInterval = time.Hour
	cfg.Logger = slog.New(rec)
	b := newMembership(t, cfg)
	if err := b.Join(ctx, member("m1")); err != nil {
		t.Fatalf("Join(seeds = unreachable and own address) = %v", err)
	}
	if n := attempts(rec, unreachable); n != 1 {
		t.Errorf("%d attempts through the unreachable seed, want 1", n)
	}
	if n := attempts(rec, own); n != 0 {
		t.Errorf("%d attempts through its own address, want 0", n)
	}
	v := latest(t, mustWatch(t, b))
	if !hasIDs("m1")(v) {
		t.Errorf("view of the new cluster = %s, want m1 alone", describe(v))
	}

	// Its own address and a reachable seed: it joins through the seed.
	port = freePort(t)
	own = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	cfg = testConfig(own, a.GossipAddr())
	cfg.BindAddr = own
	c := newMembership(t, cfg)
	mustJoin(t, c, member("m2"))
	waitView(t, mustWatch(t, c), "m0 and m2", hasIDs("m0", "m2"))
}

// TestATGSP11WatchLifecycle checks Watch before and after Join, coalescing, cancellation, and
// Leave's last view and closed channels.
func TestATGSP11WatchLifecycle(t *testing.T) {
	ctx := context.Background()
	a := newMembership(t, testConfig())

	// Before Join: the empty view with Version 1.
	cctx, cancel := context.WithCancel(ctx)
	early, err := a.Watch(cctx)
	if err != nil {
		t.Fatalf("Watch() before Join = %v", err)
	}
	if v := latest(t, early); v.Version != 1 || v.Members != nil {
		t.Errorf("view before Join = %s, want the empty view with Version 1", describe(v))
	}
	// Ending the context closes the channel.
	cancel()
	if _, n := waitClosed(t, early); n != 0 {
		t.Errorf("%d views after cancel, want none", n)
	}

	mustJoin(t, a, member("m0"))
	unread := mustWatch(t, a) // never read until b has joined
	follow := mustWatch(t, a)
	brec := newRecorder(slog.LevelDebug)
	bcfg := testConfig(a.GossipAddr())
	bcfg.Logger = slog.New(brec)
	b := newMembership(t, bcfg)
	mustJoin(t, b, member("m1"))
	want := waitView(t, follow, "m0 and m1", hasIDs("m0", "m1"))

	// The unread channel holds only the newest view.
	if v := latest(t, unread); v.Version != want.Version || !hasIDs("m0", "m1")(v) {
		t.Errorf("unread channel holds %s, want the newest view %s", describe(v), describe(want))
	}
	select {
	case v := <-unread:
		t.Errorf("unread channel held a second view %s", describe(v))
	default:
	}

	// Leave delivers the view without the member, then closes every channel.
	if err := a.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	for name, ch := range map[string]<-chan core.View{"unread": unread, "follow": follow} {
		last, n := waitClosed(t, ch)
		if n == 0 || !hasIDs("m1")(last) || last.Version <= want.Version {
			t.Errorf("%s: last view before the close %s (%d views), want m1 alone after version %d", name, describe(last), n, want.Version)
		}
	}
	if _, err := a.Watch(ctx); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("Watch() after Leave = %v, want tenure.ErrClosed", err)
	}
	if err := a.Leave(ctx); err != nil {
		t.Errorf("second Leave() = %v, want nil", err)
	}
	if addr := a.GossipAddr(); addr != "" {
		t.Errorf("GossipAddr() after Leave = %q, want \"\"", addr)
	}
	waitView(t, mustWatch(t, b), "m1 alone on b", hasIDs("m1"))
	// b learned of the leave from a's broadcast, not by suspecting a of failure.
	for _, l := range brec.lines() {
		if strings.Contains(l, "Marking m0 as failed") {
			t.Errorf("b detected the leave as a failure: %s", l)
		}
	}

	// A member alone: Leave delivers one view without it, with the next Version.
	d := newMembership(t, testConfig())
	mustJoin(t, d, member("m3"))
	dw := mustWatch(t, d)
	joined := latest(t, dw)
	if err := d.Leave(ctx); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	if last, n := waitClosed(t, dw); n != 1 || last.Version != joined.Version+1 || len(last.Members) != 0 {
		t.Errorf("alone, Leave left %d views, last %s; want one empty view with Version %d", n, describe(last), joined.Version+1)
	}

	// Leave before Join closes the channels without a view.
	c := newMembership(t, testConfig())
	ch := mustWatch(t, c)
	if err := c.Leave(ctx); err != nil {
		t.Fatalf("Leave() before Join = %v", err)
	}
	if last, n := waitClosed(t, ch); n != 1 || last.Version != 1 {
		t.Errorf("before Join, Leave left %d views, last %s; want only the Version-1 view", n, describe(last))
	}
	if err := c.Join(ctx, member("m2")); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("Join() after Leave = %v, want tenure.ErrClosed", err)
	}
}

// TestLeaveStopsJoin checks that Leave stops a Join that is still retrying its seeds.
func TestLeaveStopsJoin(t *testing.T) {
	seed := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	cfg := testConfig(seed)
	cfg.BindAddr = addr
	a := newMembership(t, cfg)
	ch := mustWatch(t, a)
	done := make(chan error, 1)
	go func() { done <- a.Join(context.Background(), member("m0")) }()
	// Let Join start retrying; Leave stops it whatever it is doing.
	time.Sleep(100 * time.Millisecond)
	if got := a.GossipAddr(); got != "" {
		t.Errorf("GossipAddr() = %q while Join is joining, want \"\"", got)
	}
	// While joining, the member has not joined: no changes, and the estimate for one member.
	if err := a.SetDraining(context.Background(), true); !errors.Is(err, gossip.ErrNotJoined) {
		t.Errorf("SetDraining() while Join is joining = %v, want gossip.ErrNotJoined", err)
	}
	if err := a.LeaveAt(context.Background(), time.Now().Add(time.Hour)); !errors.Is(err, gossip.ErrNotJoined) {
		t.Errorf("LeaveAt() while Join is joining = %v, want gossip.ErrNotJoined", err)
	}
	if got, want := a.Propagation(), gossip.PropagationOf(a, 1); got != want {
		t.Errorf("Propagation() while Join is joining = %v, want %v", got, want)
	}
	if err := a.Leave(context.Background()); err != nil {
		t.Fatalf("Leave() = %v", err)
	}
	// Leave returns once the Join has stopped gossip: the port is free.
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Errorf("after Leave, listen tcp %s: %v", addr, err)
	} else {
		_ = l.Close()
	}
	select {
	case err := <-done:
		if !errors.Is(err, tenure.ErrClosed) {
			t.Errorf("Join() stopped by Leave = %v, want tenure.ErrClosed", err)
		}
	case <-time.After(settle):
		t.Fatal("Join() still running after Leave returned")
	}
	if last, n := waitClosed(t, ch); n != 1 || last.Version != 1 {
		t.Errorf("Leave left %d views, last %s; want only the Version-1 view", n, describe(last))
	}
}

// TestATGSP22TuneOwnership checks what Tune owns: Members calls it once, Join never; what it sets
// stays, except the node name and the delegates, which Join sets.
func TestATGSP22TuneOwnership(t *testing.T) {
	port := freePort(t)
	var calls atomic.Int32
	theirs := &countingEvents{}
	cfg := testConfig()
	cfg.Tune = func(c *memberlist.Config) {
		calls.Add(1)
		fastTune(c)
		c.BindPort = port // stays
		c.Name = "tuned"
		c.Events = theirs
		c.Delegate = fixedMeta{}
		c.Alive = rejectAll{}
		c.Conflict = theirs
	}
	a := newMembership(t, cfg)
	if n := calls.Load(); n != 1 {
		t.Fatalf("Tune called %d times by Members, want 1", n)
	}
	mustJoin(t, a, member("m0"))
	if want := net.JoinHostPort("127.0.0.1", strconv.Itoa(port)); a.GossipAddr() != want {
		t.Errorf("GossipAddr() = %q, want Tune's port: %q", a.GossipAddr(), want)
	}
	b := newMembership(t, testConfig(a.GossipAddr()))
	mustJoin(t, b, member("m1"))
	// b knows a by its member ID and data; a, whose Tune installed a delegate that rejects every
	// node, lists b.
	v := waitView(t, mustWatch(t, b), "m0 and m1 on b", hasIDs("m0", "m1"))
	if got, _ := find(v, "m0"); !sameMember(got, member("m0")) {
		t.Errorf("m0 on b = %+v, want %+v", got, member("m0"))
	}
	waitView(t, mustWatch(t, a), "m0 and m1 on a", hasIDs("m0", "m1"))
	if n := theirs.count.Load(); n != 0 {
		t.Errorf("Tune's delegates got %d events, want none", n)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("Tune called %d times after Join, want 1", n)
	}
}

// countingEvents counts the events and conflicts it is given.
type countingEvents struct{ count atomic.Int32 }

func (c *countingEvents) NotifyJoin(*memberlist.Node)          { c.count.Add(1) }
func (c *countingEvents) NotifyLeave(*memberlist.Node)         { c.count.Add(1) }
func (c *countingEvents) NotifyUpdate(*memberlist.Node)        { c.count.Add(1) }
func (c *countingEvents) NotifyConflict(_, _ *memberlist.Node) { c.count.Add(1) }

// fixedMeta is a Delegate whose metadata no Membership decodes.
type fixedMeta struct{}

func (fixedMeta) NodeMeta(int) []byte             { return []byte{0, 0} }
func (fixedMeta) NotifyMsg([]byte)                {}
func (fixedMeta) GetBroadcasts(int, int) [][]byte { return nil }
func (fixedMeta) LocalState(bool) []byte          { return nil }
func (fixedMeta) MergeRemoteState([]byte, bool)   {}

// rejectAll is an AliveDelegate that rejects every node.
type rejectAll struct{}

func (rejectAll) NotifyAlive(*memberlist.Node) error { return errors.New("rejected") }

// TestATGSP26DoneContexts checks that Join, Watch, SetDraining, LeaveAt and Leave return a done
// context's error first and change nothing, before Join, after it and after Leave.
func TestATGSP26DoneContexts(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancel2 := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel2()
	leaveAt := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, done := range []context.Context{canceled, expired} {
		want := done.Err()
		bg := context.Background()
		a := newMembership(t, testConfig())

		// Before Join.
		if err := a.Join(done, member("m0")); err != want {
			t.Errorf("Join(done) = %v, want %v", err, want)
		}
		if err := a.Join(done, core.Member{}); err != want {
			t.Errorf("Join(done, invalid) = %v, want %v", err, want)
		}
		if ch, err := a.Watch(done); err != want || ch != nil {
			t.Errorf("Watch(done) = %v, %v; want nil, %v", ch, err, want)
		}
		if err := a.SetDraining(done, true); err != want {
			t.Errorf("SetDraining(done) = %v, want %v", err, want)
		}
		if err := a.LeaveAt(done, leaveAt); err != want {
			t.Errorf("LeaveAt(done) = %v, want %v", err, want)
		}
		if err := a.Leave(done); err != want {
			t.Errorf("Leave(done) = %v, want %v", err, want)
		}
		if addr := a.GossipAddr(); addr != "" {
			t.Errorf("GossipAddr() = %q after Join(done), want \"\"", addr)
		}
		w := mustWatch(t, a) // Leave(done) did not close a
		if v := latest(t, w); v.Version != 1 {
			t.Errorf("view after done calls = %s, want Version 1", describe(v))
		}

		// After Join.
		self := member("m0")
		self.JoinAt = time.Date(2029, 1, 1, 0, 0, 0, 0, time.UTC)
		mustJoin(t, a, self)
		v := latest(t, w)
		if err := a.Join(done, member("m0")); err != want {
			t.Errorf("joined: Join(done) = %v, want %v", err, want)
		}
		if err := a.SetDraining(done, true); err != want {
			t.Errorf("joined: SetDraining(done) = %v, want %v", err, want)
		}
		if err := a.LeaveAt(done, leaveAt); err != want {
			t.Errorf("joined: LeaveAt(done) = %v, want %v", err, want)
		}
		if err := a.LeaveAt(done, time.Unix(0, 0)); err != want {
			t.Errorf("joined: LeaveAt(done, invalid) = %v, want %v", err, want)
		}
		if err := a.Leave(done); err != want {
			t.Errorf("joined: Leave(done) = %v, want %v", err, want)
		}
		if a.GossipAddr() == "" {
			t.Error("joined: GossipAddr() = \"\" after Leave(done), want the address")
		}
		select {
		case nv := <-w:
			t.Errorf("joined: view %s after done calls, want none after %s", describe(nv), describe(v))
		default:
		}

		// After Leave.
		if err := a.Leave(bg); err != nil {
			t.Fatalf("Leave() = %v", err)
		}
		if err := a.Join(done, member("m0")); err != want {
			t.Errorf("closed: Join(done) = %v, want %v", err, want)
		}
		if _, err := a.Watch(done); err != want {
			t.Errorf("closed: Watch(done) = %v, want %v", err, want)
		}
		if err := a.SetDraining(done, true); err != want {
			t.Errorf("closed: SetDraining(done) = %v, want %v", err, want)
		}
		if err := a.LeaveAt(done, leaveAt); err != want {
			t.Errorf("closed: LeaveAt(done) = %v, want %v", err, want)
		}
		if err := a.Leave(done); err != want {
			t.Errorf("closed: Leave(done) = %v, want %v", err, want)
		}
	}
}
