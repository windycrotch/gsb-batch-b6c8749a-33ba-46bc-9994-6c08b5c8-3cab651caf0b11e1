// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// wantRequests fails the test unless rec recorded exactly the requests named want, in order.
func wantRequests(t *testing.T, step string, rec *recorder, want ...string) {
	t.Helper()
	if got := rec.names(); !slices.Equal(got, want) {
		t.Errorf("%s: requests %q, want %q", step, got, want)
	}
}

// wantErr fails the test unless err's text is want.
func wantErr(t *testing.T, step string, err error, want string) {
	t.Helper()
	if got := errText(err); got != want {
		t.Errorf("%s: error %s, want %s", step, got, want)
	}
}

// sessionLease returns the lease of holder's session key, failing the test when the key is
// absent.
func (e *testEtcd) sessionLease(t *testing.T, holder string) clientv3.LeaseID {
	t.Helper()
	kv := e.get(t, sessionKey(e.prefix, holder))
	if kv == nil {
		t.Fatalf("no session key of %q", holder)
	}
	if string(kv.Value) != sessionValue || kv.Lease == 0 {
		t.Fatalf("session key of %q: value %q, lease %016x; want an empty value with a lease", holder, kv.Value, kv.Lease)
	}
	return clientv3.LeaseID(kv.Lease)
}

// wantGone fails the test unless etcd has no lease and no session key for holder.
func (e *testEtcd) wantGone(t *testing.T, holder string, lease clientv3.LeaseID) {
	t.Helper()
	if kv := e.get(t, sessionKey(e.prefix, holder)); kv != nil {
		t.Errorf("the session key of %q still exists, lease %016x", holder, kv.Lease)
	}
	if ttl, _ := e.ttl(t, lease); ttl != -1 {
		t.Errorf("lease %016x of %q has TTL %d, want it revoked (-1)", int64(lease), holder, ttl)
	}
}

// TestLeaseTTL checks ETC-100's TTL: max(1, ⌈LeaseDuration / 1s⌉) seconds.
func TestLeaseTTL(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want int64
	}{
		{time.Nanosecond, 1}, {999 * time.Millisecond, 1}, {time.Second, 1}, {time.Second + 1, 2},
		{2500 * time.Millisecond, 3}, {3 * time.Second, 3}, {15 * time.Second, 15}, {24 * time.Hour, 86400},
	} {
		if got := leaseTTL(c.d); got != c.want {
			t.Errorf("leaseTTL(%v) = %d, want %d", c.d, got, c.want)
		}
	}
}

// TestATETC04Sessions checks ETC-100, ETC-110 and ETC-120 (AT-ETC-04): KeepAlive grants a lease of
// at least 3 s for timing T with three requests, renews it with one keep-alive request to above
// 2 s left, keeps it under a shorter timing, refuses a longer one and an invalid one with no
// request, and ends a session not renewed for LeaseDuration, revoking its lease. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC04Sessions(t *testing.T) {
	e := newEtcd(t)
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	ctx := t.Context()
	const h = "a/1"

	// Arguments: ctx first, then the configuration, then holder and timing; no request.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	wantErr(t, "canceled ctx", s.KeepAlive(canceled, "", core.Timing{}), "context canceled")
	wantErr(t, "configuration", NewStore(c, "").KeepAlive(ctx, "", core.Timing{}), `etcd: invalid prefix "": is empty`)
	wantErr(t, "empty holder", s.KeepAlive(ctx, "", core.Timing{}), `etcd: KeepAlive: invalid holder "": is empty`)
	wantErr(t, "empty member", s.KeepAlive(ctx, "/1", T), `etcd: KeepAlive: invalid holder "/1": member ID "" is empty`)
	invalid := T
	invalid.SlotGrace = time.Second
	wantErr(t, "invalid timing", s.KeepAlive(ctx, h, invalid), "etcd: KeepAlive: core: invalid timing: SlotGrace 1s must be at least LeaseDuration 3s")
	if !errors.Is(s.KeepAlive(ctx, h, invalid), core.ErrInvalidTiming) {
		t.Error("the invalid timing's error does not match core.ErrInvalidTiming")
	}
	wantRequests(t, "argument errors", rec)

	// Open: one read, one grant, one commit.
	if err := s.KeepAlive(ctx, h, T); err != nil {
		t.Fatalf("open: %v", err)
	}
	wantRequests(t, "open", rec, "KV.Txn", "Lease.Grant", "KV.Txn")
	lease := e.sessionLease(t, h)
	if ttl, granted := e.ttl(t, lease); granted < 3 || ttl < 2 {
		t.Errorf("open: lease TTL %d of %d granted, want a granted TTL of at least 3 s", ttl, granted)
	}

	// Renew: one keep-alive request, which leaves more than 2 s.
	time.Sleep(1500 * time.Millisecond)
	if ttl, _ := e.ttl(t, lease); ttl > 1 {
		t.Errorf("before the renewal: TTL %d, want at most 1 s left after 1.5 s", ttl)
	}
	rec.reset()
	if err := s.KeepAlive(ctx, h, T); err != nil {
		t.Fatalf("renew: %v", err)
	}
	wantRequests(t, "renew", rec, "Lease.KeepAliveOnce")
	if got := rec.requests()[0].lease; got != lease {
		t.Errorf("renew: keep-alive of lease %016x, want %016x", int64(got), int64(lease))
	}
	if ttl, _ := e.ttl(t, lease); ttl < 2 {
		t.Errorf("after the renewal: TTL %d, want above 2 s left (2 in etcd's whole seconds)", ttl)
	}

	// Another timing: a shorter LeaseDuration keeps the lease; a longer one is refused with no
	// request.
	short := core.Timing{LeaseDuration: 2 * time.Second, RenewDeadline: 1500 * time.Millisecond, RetryPeriod: 500 * time.Millisecond, SlotGrace: 2 * time.Second}
	rec.reset()
	if err := s.KeepAlive(ctx, h, short); err != nil {
		t.Fatalf("shorter timing: %v", err)
	}
	wantRequests(t, "shorter timing", rec, "Lease.KeepAliveOnce")
	if got := e.sessionLease(t, h); got != lease {
		t.Errorf("shorter timing: lease %016x, want %016x kept", int64(got), int64(lease))
	}
	long := core.Timing{LeaseDuration: 10 * time.Second, RenewDeadline: 8 * time.Second, RetryPeriod: 2 * time.Second, SlotGrace: 10 * time.Second}
	rec.reset()
	wantErr(t, "longer timing", s.KeepAlive(ctx, h, long), `etcd: KeepAlive: LeaseDuration 10s needs a lease of 10s, and the session of "a/1" has 3s`)
	wantRequests(t, "longer timing", rec)
	if err := s.KeepAlive(ctx, h, T); err != nil {
		t.Fatalf("renew after the refusal: %v", err)
	}
	if got := e.sessionLease(t, h); got != lease {
		t.Errorf("after the refusal: lease %016x, want %016x kept", int64(got), int64(lease))
	}

	// Not renewed for LeaseDuration on the Store's clock: lost, with the lease revoked, then
	// ended with no request.
	s.now = func() time.Time { return time.Now().Add(T.LeaseDuration) }
	rec.reset()
	err := s.KeepAlive(ctx, h, T)
	wantErr(t, "late renewal", err, `etcd: session "a/1" lost: not renewed for 3s: tenure: session lost`)
	if !errors.Is(err, tenure.ErrSessionLost) {
		t.Error("late renewal: the error does not match tenure.ErrSessionLost")
	}
	wantRequests(t, "late renewal", rec, "Lease.Revoke")
	e.wantGone(t, h, lease)
	rec.reset()
	err = s.KeepAlive(ctx, h, T)
	wantErr(t, "after the loss", err, `etcd: session "a/1" ended: tenure: session lost`)
	if !errors.Is(err, tenure.ErrSessionLost) {
		t.Error("after the loss: the error does not match tenure.ErrSessionLost")
	}
	wantRequests(t, "after the loss", rec)
}

// TestOpenSessionEndsOtherIncarnation checks ETC-110 and ETC-120: opening a holder's session
// revokes the leases of the other sessions of its member ID, whose holders then find their
// session lost (lease not found) and from then on ended with no request; a Store adopts the
// session another Store opened for the same holder; and an open whose commits keep conflicting
// gives up after 3, revoking the one lease it granted.
func TestOpenSessionEndsOtherIncarnation(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	ca, reca := e.client(t)
	cb, recb := e.client(t)
	a, b := NewStore(ca, e.prefix), NewStore(cb, e.prefix)

	if err := a.KeepAlive(ctx, "a/1", T); err != nil {
		t.Fatal(err)
	}
	if err := a.KeepAlive(ctx, "c/1", T); err != nil {
		t.Fatal(err)
	}
	lease1, other := e.sessionLease(t, "a/1"), e.sessionLease(t, "c/1")

	// b opens a/2: it revokes a/1's lease before it grants its own.
	if err := b.KeepAlive(ctx, "a/2", T); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "open a/2", recb, "KV.Txn", "Lease.Revoke", "Lease.Grant", "KV.Txn")
	if got := recb.requests()[1].lease; got != lease1 {
		t.Errorf("open a/2 revoked lease %016x, want a/1's %016x", int64(got), int64(lease1))
	}
	lease2 := e.sessionLease(t, "a/2")
	e.wantGone(t, "a/1", lease1)
	if e.sessionLease(t, "c/1") != other {
		t.Error("the session of c/1, another member, changed")
	}

	// a/1 is lost at its next renewal, then ended with no request.
	reca.reset()
	err := a.KeepAlive(ctx, "a/1", T)
	wantErr(t, "renew a/1", err, fmt.Sprintf(`etcd: session "a/1" lost: lease %016x not found: tenure: session lost`, int64(lease1)))
	if !errors.Is(err, tenure.ErrSessionLost) {
		t.Error("renew a/1: the error does not match tenure.ErrSessionLost")
	}
	wantRequests(t, "renew a/1", reca, "Lease.KeepAliveOnce")
	reca.reset()
	wantErr(t, "renew a/1 again", a.KeepAlive(ctx, "a/1", T), `etcd: session "a/1" ended: tenure: session lost`)
	wantRequests(t, "renew a/1 again", reca)
	if err := a.KeepAlive(ctx, "c/1", T); err != nil {
		t.Errorf("renew c/1: %v", err)
	}

	// The holder a, with no incarnation, ends a/2 too; and a/2 opened again in a Store that never
	// saw it starts a new session that ends a's.
	if err := a.KeepAlive(ctx, "a", T); err != nil {
		t.Fatal(err)
	}
	e.wantGone(t, "a/2", lease2)
	wantErr(t, "renew a/2", b.KeepAlive(ctx, "a/2", T), fmt.Sprintf(`etcd: session "a/2" lost: lease %016x not found: tenure: session lost`, int64(lease2)))
	leaseA := e.sessionLease(t, "a")

	// A third Store adopts the session of a that a opened: one read and one renewal, no grant.
	cc, recc := e.client(t)
	third := NewStore(cc, e.prefix)
	if err := third.KeepAlive(ctx, "a", T); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "adopt a", recc, "KV.Txn", "Lease.KeepAliveOnce")
	if got := e.sessionLease(t, "a"); got != leaseA {
		t.Errorf("adopt a: lease %016x, want %016x", int64(got), int64(leaseA))
	}
	if err := a.KeepAlive(ctx, "a", T); err != nil {
		t.Errorf("renew a in the Store that opened it: %v", err)
	}

	// Conflicts: before each commit a raw session key of m appears with a lease of its own; the
	// open revokes the injected lease it read, commits 3 times and gives up, revoking the lease it
	// granted once.
	cd, recd := e.client(t)
	d := NewStore(cd, e.prefix)
	var injected []clientv3.LeaseID
	recd.onRequest(func(r request) {
		if r.name != "KV.Txn" || len(r.then) == 0 || !r.then[0].IsPut() {
			return
		}
		g, err := e.raw.Grant(context.Background(), 30)
		if err != nil {
			t.Errorf("grant: %v", err)
			return
		}
		injected = append(injected, g.ID)
		e.put(t, sessionKey(e.prefix, "m/x"), "", clientv3.WithLease(g.ID))
	})
	wantErr(t, "conflicts", d.KeepAlive(ctx, "m/1", T), `etcd: KeepAlive: session "m/1": 3 conflicting transactions`)
	recd.onRequest(nil)
	wantRequests(t, "conflicts", recd,
		"KV.Txn", "Lease.Grant", "KV.Txn",
		"KV.Txn", "Lease.Revoke", "KV.Txn",
		"KV.Txn", "Lease.Revoke", "KV.Txn",
		"Lease.Revoke")
	reqs := recd.requests()
	if len(reqs) == 10 && len(injected) == 3 {
		if reqs[4].lease != injected[0] || reqs[7].lease != injected[1] {
			t.Errorf("conflicts revoked %016x and %016x, want the injected %016x and %016x",
				int64(reqs[4].lease), int64(reqs[7].lease), int64(injected[0]), int64(injected[1]))
		}
		if kv := e.get(t, sessionKey(e.prefix, "m/1")); kv != nil {
			t.Errorf("conflicts: m/1 has a session key")
		}
		granted := reqs[9].lease
		if granted == injected[2] {
			t.Error("conflicts: the last revocation is of the injected lease, want the granted one")
		}
		if ttl, _ := e.ttl(t, granted); ttl != -1 {
			t.Errorf("conflicts: the granted lease has TTL %d, want it revoked", ttl)
		}
	}
	// The Store keeps no state for m/1: a later open succeeds and ends the injected session.
	recd.reset()
	if err := d.KeepAlive(ctx, "m/1", T); err != nil {
		t.Fatalf("open m/1 after the conflicts: %v", err)
	}
	wantRequests(t, "open m/1 after the conflicts", recd, "KV.Txn", "Lease.Revoke", "Lease.Grant", "KV.Txn")
	if len(injected) == 3 {
		e.wantGone(t, "m/x", injected[2])
	}
}

// TestCloseSessionRevokes checks ETC-140: CloseSession revokes the session's lease, which deletes
// its session key and the keys on its lease, clears the records that still name the holder,
// keeping their terms, leaves other records alone, and ends the holder in the Store with no
// request after it; it also closes a session another Store opened, and an unknown holder.
// Conflicting writes make it give up after 3 transactions.
func TestCloseSessionRevokes(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	p := e.prefix

	if err := s.KeepAlive(ctx, "a/1", T); err != nil {
		t.Fatal(err)
	}
	lease := e.sessionLease(t, "a/1")
	// Records as a grant leaves them: x/0 held by a/1 (holder key on its lease); x/1 whose holder
	// key went with an earlier lease; y/2 held by b/1; x/3 whose holder key names b/1 while its
	// term key still names a/1; x/6 whose holder key, on no lease, names a/1 at a later term than
	// its term key; x/7 cleared already; x/5 whose term key names a/1 but whose holder key is
	// malformed; and keys outside the layout or with malformed values.
	e.put(t, holderKey(p, "x", 0), "5 a/1", clientv3.WithLease(lease))
	e.put(t, termKey(p, "x", 0), "5 a/1")
	e.put(t, termKey(p, "x", 1), "7 a/1")
	e.put(t, holderKey(p, "y", 2), "9 b/1")
	e.put(t, termKey(p, "y", 2), "9 b/1")
	e.put(t, holderKey(p, "x", 3), "4 b/1")
	e.put(t, termKey(p, "x", 3), "3 a/1")
	e.put(t, holderKey(p, "x", 6), "8 a/1")
	e.put(t, termKey(p, "x", 6), "7 a/1")
	e.put(t, termKey(p, "x", 7), "4")
	e.put(t, holderKey(p, "x", 5), "zzz")
	e.put(t, termKey(p, "x", 5), "5 a/1")
	e.put(t, holderKey(p, "x", 0)+"/split", "zzz")
	e.put(t, termKey(p, "x", 9), "bad a/1")
	untouched := []string{
		holderKey(p, "y", 2), termKey(p, "y", 2), holderKey(p, "x", 3), termKey(p, "x", 3), termKey(p, "x", 7),
		holderKey(p, "x", 5), termKey(p, "x", 5), holderKey(p, "x", 0) + "/split", termKey(p, "x", 9),
	}
	revs := map[string]int64{}
	for _, k := range untouched {
		revs[k] = e.get(t, k).ModRevision
	}

	rec.reset()
	if err := s.CloseSession(ctx, "a/1"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close a/1", rec, "KV.Get", "Lease.Revoke", "KV.Get", "KV.Txn")
	e.wantGone(t, "a/1", lease)
	for _, shard := range []int{0, 6} {
		if kv := e.get(t, holderKey(p, "x", shard)); kv != nil {
			t.Errorf("holder key of x/%d = %q, want it deleted", shard, kv.Value)
		}
	}
	for k, want := range map[string]string{termKey(p, "x", 0): "5", termKey(p, "x", 1): "7", termKey(p, "x", 6): "8"} {
		if kv := e.get(t, k); kv == nil || string(kv.Value) != want {
			t.Errorf("%s = %v, want %q", k, kv, want)
		}
	}
	for _, k := range untouched {
		if kv := e.get(t, k); kv == nil || kv.ModRevision != revs[k] {
			t.Errorf("%s changed: %v", k, kv)
		}
	}
	rec.reset()
	err := s.KeepAlive(ctx, "a/1", T)
	wantErr(t, "renew a/1", err, `etcd: session "a/1" ended: tenure: session lost`)
	if !errors.Is(err, tenure.ErrSessionLost) {
		t.Error("renew a/1: the error does not match tenure.ErrSessionLost")
	}
	wantRequests(t, "renew a/1", rec)
	if err := s.CloseSession(ctx, "a/1"); err != nil {
		t.Errorf("close a/1 again: %v", err)
	}

	// A session another Store opened: its key's lease is revoked, and that Store finds it lost.
	co, _ := e.client(t)
	o := NewStore(co, e.prefix)
	if err := o.KeepAlive(ctx, "b/2", T); err != nil {
		t.Fatal(err)
	}
	leaseB := e.sessionLease(t, "b/2")
	rec.reset()
	if err := s.CloseSession(ctx, "b/2"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close b/2", rec, "KV.Get", "Lease.Revoke", "KV.Get")
	e.wantGone(t, "b/2", leaseB)
	wantErr(t, "renew b/2 where it was opened", o.KeepAlive(ctx, "b/2", T),
		fmt.Sprintf(`etcd: session "b/2" lost: lease %016x not found: tenure: session lost`, int64(leaseB)))
	wantErr(t, "renew b/2 where it was closed", s.KeepAlive(ctx, "b/2", T), `etcd: session "b/2" ended: tenure: session lost`)

	// An unknown holder: nothing to revoke, and it can open no session in this Store.
	rec.reset()
	if err := s.CloseSession(ctx, "c/1"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close c/1", rec, "KV.Get", "KV.Get")
	rec.reset()
	wantErr(t, "open c/1", s.KeepAlive(ctx, "c/1", T), `etcd: session "c/1" ended: tenure: session lost`)
	wantRequests(t, "open c/1", rec)

	// Arguments: no request.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	rec.reset()
	wantErr(t, "canceled ctx", s.CloseSession(canceled, ""), "context canceled")
	wantErr(t, "configuration", NewStore(c, "/p/").CloseSession(ctx, ""), `etcd: invalid prefix "/p/": ends with "/"`)
	wantErr(t, "empty holder", s.CloseSession(ctx, ""), `etcd: CloseSession: invalid holder "": is empty`)
	wantRequests(t, "argument errors", rec)

	// Conflicts: before each clearing transaction the record d/1 holds changes, still naming
	// d/1; CloseSession reads again and gives up after 3 transactions.
	e.put(t, termKey(p, "z", 5), "6 d/1")
	rec.onRequest(func(r request) {
		if r.name == "KV.Txn" {
			e.put(t, termKey(p, "z", 5), "6 d/1")
		}
	})
	rec.reset()
	wantErr(t, "conflicts", s.CloseSession(ctx, "d/1"), `etcd: CloseSession: "d/1": 3 conflicting transactions`)
	rec.onRequest(nil)
	wantRequests(t, "conflicts", rec, "KV.Get", "KV.Get", "KV.Txn", "KV.Get", "KV.Txn", "KV.Get", "KV.Txn")
	if err := s.CloseSession(ctx, "d/1"); err != nil {
		t.Fatalf("close d/1 without conflicts: %v", err)
	}
	if kv := e.get(t, termKey(p, "z", 5)); kv == nil || string(kv.Value) != "6" {
		t.Errorf("term key of z/5 = %v, want 6", kv)
	}
}

// TestCloseSessionManyRecords checks that CloseSession clears more records than one transaction
// of etcd's default limit of operations holds.
func TestCloseSessionManyRecords(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	const n = 2*maxClearsPerTxn + 1
	for i := range n {
		e.put(t, termKey(e.prefix, "x", i), fmt.Sprintf("%d h/1", i+1))
	}
	if err := s.CloseSession(ctx, "h/1"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close", rec, "KV.Get", "KV.Get", "KV.Txn", "KV.Txn", "KV.Txn")
	for i := range n {
		if kv := e.get(t, termKey(e.prefix, "x", i)); kv == nil || string(kv.Value) != fmt.Sprint(i+1) {
			t.Errorf("term key of x/%d = %v, want %d", i, kv, i+1)
		}
	}
}

// TestSessionLocalExpiry checks ETC-120's local check on the Store's clock: a renewal sent just
// before LeaseDuration since the latest one renews and restarts the count from when it was sent,
// with the Timing it carries; a call at exactly LeaseDuration after it finds the session lost.
func TestSessionLocalExpiry(t *testing.T) {
	e := newEtcd(t)
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	ctx := t.Context()
	const h = "a/1"
	base := time.Now()
	clock := base
	s.now = func() time.Time { return clock }

	if err := s.KeepAlive(ctx, h, T); err != nil {
		t.Fatalf("open: %v", err)
	}
	lease := e.sessionLease(t, h)

	// Just before LeaseDuration (above RenewDeadline): renewed, from this renewal on.
	clock = base.Add(T.LeaseDuration - time.Nanosecond)
	if err := s.KeepAlive(ctx, h, T); err != nil {
		t.Fatalf("renew just before LeaseDuration: %v", err)
	}
	// Just before LeaseDuration after that renewal, with a shorter Timing: renewed.
	short := core.Timing{LeaseDuration: 2 * time.Second, RenewDeadline: 1500 * time.Millisecond, RetryPeriod: 500 * time.Millisecond, SlotGrace: 2 * time.Second}
	clock = clock.Add(T.LeaseDuration - time.Nanosecond)
	if err := s.KeepAlive(ctx, h, short); err != nil {
		t.Fatalf("renew just before LeaseDuration after the latest renewal: %v", err)
	}
	// Exactly the shorter LeaseDuration after the latest renewal: lost, and the lease revoked.
	clock = clock.Add(short.LeaseDuration)
	rec.reset()
	wantErr(t, "at LeaseDuration", s.KeepAlive(ctx, h, short), `etcd: session "a/1" lost: not renewed for 2s: tenure: session lost`)
	wantRequests(t, "at LeaseDuration", rec, "Lease.Revoke")
	e.wantGone(t, h, lease)
}

// TestOpenRaces checks ETC-110 against writes that land between an open's read and its commit: a
// session key of the member ID itself fails the commit, and the next round revokes it; holder's
// own session key, opened by another Store, is adopted, and the lease the open granted is revoked;
// a lease that ends between the read and the adoption, or before the open revokes it, is gone
// already; an adopted lease shorter than the Timing needs is refused, and the Store keeps no state.
func TestOpenRaces(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	grant := func() clientv3.LeaseID {
		g, err := e.raw.Grant(context.Background(), 30)
		if err != nil {
			t.Fatalf("grant: %v", err)
		}
		return g.ID
	}
	// once makes rec run f before the first request that match accepts, then nothing more.
	once := func(rec *recorder, match func(r request) bool, f func(r request)) {
		rec.onRequest(func(r request) {
			if match(r) {
				rec.onRequest(nil)
				f(r)
			}
		})
	}
	isCommit := func(r request) bool { return r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() }

	t.Run("member key", func(t *testing.T) {
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		var injected clientv3.LeaseID
		once(rec, isCommit, func(request) {
			injected = grant()
			e.put(t, sessionKey(e.prefix, "m"), "", clientv3.WithLease(injected))
		})
		if err := s.KeepAlive(ctx, "m/1", T); err != nil {
			t.Fatal(err)
		}
		wantRequests(t, "open", rec, "KV.Txn", "Lease.Grant", "KV.Txn", "KV.Txn", "Lease.Revoke", "KV.Txn")
		if reqs := rec.requests(); len(reqs) == 6 && reqs[4].lease != injected {
			t.Errorf("revoked %016x, want the injected %016x", int64(reqs[4].lease), int64(injected))
		}
		e.wantGone(t, "m", injected)
		e.sessionLease(t, "m/1")
	})

	t.Run("own key", func(t *testing.T) {
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		var injected clientv3.LeaseID
		once(rec, isCommit, func(request) {
			injected = grant()
			e.put(t, sessionKey(e.prefix, "o/1"), "", clientv3.WithLease(injected))
		})
		if err := s.KeepAlive(ctx, "o/1", T); err != nil {
			t.Fatal(err)
		}
		wantRequests(t, "open", rec, "KV.Txn", "Lease.Grant", "KV.Txn", "KV.Txn", "Lease.KeepAliveOnce", "Lease.Revoke")
		reqs := rec.requests()
		if len(reqs) != 6 {
			return
		}
		if reqs[4].lease != injected {
			t.Errorf("adopted %016x, want the injected %016x", int64(reqs[4].lease), int64(injected))
		}
		granted := reqs[5].lease
		if granted == injected {
			t.Fatal("revoked the adopted lease, want the granted one")
		}
		if ttl, _ := e.ttl(t, granted); ttl != -1 {
			t.Errorf("the granted lease has TTL %d, want it revoked", ttl)
		}
		if got := e.sessionLease(t, "o/1"); got != injected {
			t.Errorf("session key on %016x, want the adopted %016x", int64(got), int64(injected))
		}
		rec.reset()
		if err := s.KeepAlive(ctx, "o/1", T); err != nil {
			t.Fatal(err)
		}
		if reqs := rec.requests(); len(reqs) != 1 || reqs[0].name != "Lease.KeepAliveOnce" || reqs[0].lease != injected {
			t.Errorf("renewal: requests %+v, want one keep-alive of %016x", reqs, int64(injected))
		}
	})

	t.Run("adopted lease ends", func(t *testing.T) {
		ca, _ := e.client(t)
		if err := NewStore(ca, e.prefix).KeepAlive(ctx, "p/1", T); err != nil {
			t.Fatal(err)
		}
		lease := e.sessionLease(t, "p/1")
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		once(rec, func(r request) bool { return r.name == "Lease.KeepAliveOnce" }, func(request) {
			if _, err := e.raw.Revoke(context.Background(), lease); err != nil {
				t.Errorf("revoke: %v", err)
			}
		})
		if err := s.KeepAlive(ctx, "p/1", T); err != nil {
			t.Fatal(err)
		}
		wantRequests(t, "open", rec, "KV.Txn", "Lease.KeepAliveOnce", "KV.Txn", "Lease.Grant", "KV.Txn")
		if got := e.sessionLease(t, "p/1"); got == lease {
			t.Error("the session key is on the ended lease")
		}
	})

	t.Run("other lease ends", func(t *testing.T) {
		ca, _ := e.client(t)
		if err := NewStore(ca, e.prefix).KeepAlive(ctx, "q/1", T); err != nil {
			t.Fatal(err)
		}
		lease := e.sessionLease(t, "q/1")
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		once(rec, func(r request) bool { return r.name == "Lease.Revoke" }, func(request) {
			if _, err := e.raw.Revoke(context.Background(), lease); err != nil {
				t.Errorf("revoke: %v", err)
			}
		})
		if err := s.KeepAlive(ctx, "q/2", T); err != nil {
			t.Fatal(err)
		}
		wantRequests(t, "open", rec, "KV.Txn", "Lease.Revoke", "Lease.Grant", "KV.Txn")
		e.sessionLease(t, "q/2")
	})

	t.Run("adopted lease too short", func(t *testing.T) {
		ca, _ := e.client(t)
		if err := NewStore(ca, e.prefix).KeepAlive(ctx, "r/1", T); err != nil {
			t.Fatal(err)
		}
		lease := e.sessionLease(t, "r/1")
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		long := core.Timing{LeaseDuration: 10 * time.Second, RenewDeadline: 8 * time.Second, RetryPeriod: 2 * time.Second, SlotGrace: 10 * time.Second}
		wantErr(t, "adopt", s.KeepAlive(ctx, "r/1", long), `etcd: KeepAlive: LeaseDuration 10s needs a lease of 10s, and the session of "r/1" has 3s`)
		wantRequests(t, "adopt", rec, "KV.Txn", "Lease.KeepAliveOnce")
		rec.reset()
		if err := s.KeepAlive(ctx, "r/1", T); err != nil {
			t.Fatal(err)
		}
		wantRequests(t, "adopt with T", rec, "KV.Txn", "Lease.KeepAliveOnce")
		if got := e.sessionLease(t, "r/1"); got != lease {
			t.Errorf("session key on %016x, want %016x kept", int64(got), int64(lease))
		}
	})
}

// TestSessionEndsMidCall checks ETC-110, ETC-120 and ETC-140 for a session that ends while a call
// is under way: an open whose commit fails revokes the lease it granted, also when ctx is done;
// an open that CloseSession ends before it finishes revokes the lease it granted; a renewal that
// the session's end overtakes reports the end; and CloseSession revokes the lease the Store knows
// also when the session key is gone.
func TestSessionEndsMidCall(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	isCommit := func(r request) bool { return r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() }

	// The commit fails as ctx ends: the granted lease is revoked all the same.
	callCtx, cancel := context.WithCancel(ctx)
	rec.onRequest(func(r request) {
		if isCommit(r) {
			cancel()
		}
	})
	wantErr(t, "commit canceled", s.KeepAlive(callCtx, "a/1", T), "etcd: KeepAlive: context canceled")
	rec.onRequest(nil)
	wantRequests(t, "commit canceled", rec, "KV.Txn", "Lease.Grant", "KV.Txn", "Lease.Revoke")
	if reqs := rec.requests(); len(reqs) == 4 {
		if ttl, _ := e.ttl(t, reqs[3].lease); ttl != -1 {
			t.Errorf("commit canceled: the granted lease has TTL %d, want it revoked", ttl)
		}
	}
	if kv := e.get(t, sessionKey(e.prefix, "a/1")); kv != nil {
		t.Error("commit canceled: a/1 has a session key")
	}
	rec.reset()
	if err := s.KeepAlive(ctx, "a/1", T); err != nil {
		t.Fatalf("open after the failure: %v", err)
	}
	wantRequests(t, "open after the failure", rec, "KV.Txn", "Lease.Grant", "KV.Txn")

	// CloseSession runs between the open's read and its commit: the open ends, revoking its lease.
	rec.reset()
	rec.onRequest(func(r request) {
		if isCommit(r) {
			rec.onRequest(nil)
			if err := s.CloseSession(ctx, "b/1"); err != nil {
				t.Errorf("close: %v", err)
			}
		}
	})
	wantErr(t, "closed while opening", s.KeepAlive(ctx, "b/1", T), `etcd: session "b/1" ended: tenure: session lost`)
	wantRequests(t, "closed while opening", rec, "KV.Txn", "Lease.Grant", "KV.Txn", "KV.Get", "KV.Get", "Lease.Revoke")
	if reqs := rec.requests(); len(reqs) == 6 {
		e.wantGone(t, "b/1", reqs[5].lease)
	}

	// The session ends while its renewal is on its way: the renewal reports the end.
	if err := s.KeepAlive(ctx, "c/1", T); err != nil {
		t.Fatal(err)
	}
	rec.onRequest(func(r request) {
		if r.name == "Lease.KeepAliveOnce" {
			rec.onRequest(nil)
			s.end("c/1")
		}
	})
	wantErr(t, "ended while renewing", s.KeepAlive(ctx, "c/1", T), `etcd: session "c/1" ended: tenure: session lost`)

	// CloseSession revokes the lease the Store knows, though the session key is gone.
	if err := s.KeepAlive(ctx, "d/1", T); err != nil {
		t.Fatal(err)
	}
	lease := e.sessionLease(t, "d/1")
	if _, err := e.raw.Delete(ctx, sessionKey(e.prefix, "d/1")); err != nil {
		t.Fatal(err)
	}
	rec.reset()
	if err := s.CloseSession(ctx, "d/1"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close d/1", rec, "KV.Get", "Lease.Revoke", "KV.Get")
	e.wantGone(t, "d/1", lease)
}
