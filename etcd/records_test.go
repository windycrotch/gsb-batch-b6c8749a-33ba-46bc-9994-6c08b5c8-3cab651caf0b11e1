// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// keepAlive calls KeepAlive and fails the test unless it succeeds.
func keepAlive(t testing.TB, s *Store, holder string, timing core.Timing) {
	t.Helper()
	if err := s.KeepAlive(t.Context(), holder, timing); err != nil {
		t.Fatalf("KeepAlive(%q) = %v, want nil", holder, err)
	}
}

// acquire calls Acquire and fails the test unless it grants a term.
func acquire(t testing.TB, s *Store, holder, space string, shard int) core.Term {
	t.Helper()
	term, err := s.Acquire(t.Context(), holder, space, shard)
	if err != nil || term == 0 {
		t.Fatalf("Acquire(%q, %q, %d) = %d, %v, want a term", holder, space, shard, term, err)
	}
	return term
}

// release calls Release and fails the test unless it returns nil.
func release(t testing.TB, s *Store, holder, space string, shard int, term core.Term) {
	t.Helper()
	if err := s.Release(t.Context(), holder, space, shard, term); err != nil {
		t.Fatalf("Release(%q, %q, %d, %d) = %v, want nil", holder, space, shard, term, err)
	}
}

// wantHeld checks that Acquire of shard x/<shard> refuses holder with a *tenure.HeldError
// naming by, with RetryAfter retry.
func wantHeld(t testing.TB, s *Store, holder string, shard int, by string, retry time.Duration) {
	t.Helper()
	const space = "x"
	want := &tenure.HeldError{Holder: by, RetryAfter: retry}
	term, err := s.Acquire(t.Context(), holder, space, shard)
	var held *tenure.HeldError
	if term != 0 || !errors.As(err, &held) || *held != *want {
		t.Fatalf("Acquire(%q, %q, %d) = %d, %s, want 0, %v", holder, space, shard, term, errText(err), want)
	}
}

// wantLost fails the test unless err's text is want and err matches tenure.ErrSessionLost.
func wantLost(t testing.TB, step string, err error, want string) {
	t.Helper()
	if got := errText(err); got != want {
		t.Errorf("%s: error %s, want %s", step, got, want)
	}
	if !errors.Is(err, tenure.ErrSessionLost) {
		t.Errorf("%s: the error does not match tenure.ErrSessionLost", step)
	}
}

// holding returns the shard's record as the raw client reads its two keys, parsed as Holdings
// parses them.
func (e *testEtcd) holding(t testing.TB, space string, shard int) tenure.Holding {
	t.Helper()
	p, err := shardRecord{
		holderKV: e.get(t, holderKey(e.prefix, space, shard)),
		termKV:   e.get(t, termKey(e.prefix, space, shard)),
	}.parse()
	if err != nil {
		t.Fatalf("record %s/%d: %v", space, shard, err)
	}
	return p.holding(space, shard)
}

// wantKeys fails the test unless the shard's holder key has value hv ("" for absent) on lease
// and its term key has value tv ("" for absent).
func (e *testEtcd) wantKeys(t testing.TB, step, space string, shard int, hv string, lease clientv3.LeaseID, tv string) {
	t.Helper()
	value := func(key string) (string, clientv3.LeaseID) {
		kv := e.get(t, key)
		if kv == nil {
			return "", clientv3.NoLease
		}
		return string(kv.Value), clientv3.LeaseID(kv.Lease)
	}
	if got, l := value(holderKey(e.prefix, space, shard)); got != hv || l != lease {
		t.Errorf("%s: holder key of %s/%d = %q on lease %016x, want %q on %016x", step, space, shard, got, int64(l), hv, int64(lease))
	}
	if got, _ := value(termKey(e.prefix, space, shard)); got != tv {
		t.Errorf("%s: term key of %s/%d = %q, want %q", step, space, shard, got, tv)
	}
}

// rv returns the value "<term> <holder>".
func rv(term core.Term, holder string) string { return recordValue(term, holder) }

// TestATETC03ReleaseNames checks ETC-030 for Release and the other record methods: each checks
// ctx, then the configuration error, then its arguments in parameter order, and sends no
// request when one fails. The acceptance test's steps were written from the issue's text: the
// original text is unavailable.
func TestATETC03ReleaseNames(t *testing.T) {
	rec := &recorder{}
	c := offlineClient(rec)
	s := NewStore(c, "/g")
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	acq := func(_ core.Term, err error) error { return err }
	conf := func(_ tenure.Holding, err error) error { return err }
	hold := func(_ []tenure.Holding, err error) error { return err }
	long := "m/" + strings.Repeat("h", 254)
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"Release canceled", s.Release(canceled, "", "", -1, 0), "context canceled"},
		{"Release config", NewStore(nil, "/g").Release(ctx, "", "", -1, 0), "etcd: nil client"},
		{"Release prefix", NewStore(c, "").Release(ctx, "", "", -1, 0), `etcd: invalid prefix "": is empty`},
		{"Release holder", s.Release(ctx, "", "a/b", -1, 0), `etcd: Release: invalid holder "": is empty`},
		{"Release holder slash", s.Release(ctx, "/1", "a", 0, 1), `etcd: Release: invalid holder "/1": member ID "" is empty`},
		{"Release holder zero", s.Release(ctx, "m/\x00", "a", 0, 1), `etcd: Release: invalid holder "m/\x00": contains a zero byte`},
		{"Release holder long", s.Release(ctx, long, "a", 0, 1), fmt.Sprintf(`etcd: Release: invalid holder %q: is longer than 255 bytes`, long)},
		{"Release holder UTF-8", s.Release(ctx, "m/\xff", "a", 0, 1), `etcd: Release: invalid holder "m/\xff": is not valid UTF-8`},
		{"Release space", s.Release(ctx, "m/1", "a/b", -1, 0), `etcd: Release: invalid space "a/b": contains "/"`},
		{"Release empty space", s.Release(ctx, "m/1", "", 0, 1), `etcd: Release: invalid space "": is empty`},
		{"Release reserved", s.Release(ctx, "m/1", "slots", 0, 1), `etcd: Release: invalid space "slots": is reserved`},
		{"Release shard", s.Release(ctx, "m/1", "a", -1, 0), "etcd: Release: invalid shard -1: is negative"},
		{"Release term", s.Release(ctx, "m/1", "a", 0, 0), "etcd: Release: invalid term 0: is 0"},
		{"Acquire canceled", acq(s.Acquire(canceled, "", "", -1)), "context canceled"},
		{"Acquire config", acq(NewStore(c, "/g/").Acquire(ctx, "", "", -1)), `etcd: invalid prefix "/g/": ends with "/"`},
		{"Acquire holder", acq(s.Acquire(ctx, "m\x00", "", -1)), `etcd: Acquire: invalid holder "m\x00": contains a zero byte`},
		{"Acquire space", acq(s.Acquire(ctx, "m/1", "", -1)), `etcd: Acquire: invalid space "": is empty`},
		{"Acquire reserved", acq(s.Acquire(ctx, "m/1", "member", 0)), `etcd: Acquire: invalid space "member": is reserved`},
		{"Acquire shard", acq(s.Acquire(ctx, "m/1", "a", -2)), "etcd: Acquire: invalid shard -2: is negative"},
		{"Confirm canceled", conf(s.Confirm(canceled, "", "", -1, 0)), "context canceled"},
		{"Confirm config", conf(NewStore(nil, "").Confirm(ctx, "", "", -1, 0)), "etcd: nil client"},
		{"Confirm holder", conf(s.Confirm(ctx, "", "a", 0, 1)), `etcd: Confirm: invalid holder "": is empty`},
		{"Confirm space", conf(s.Confirm(ctx, "m/1", "a/b", -1, 0)), `etcd: Confirm: invalid space "a/b": contains "/"`},
		{"Confirm shard", conf(s.Confirm(ctx, "m/1", "a", -1, 0)), "etcd: Confirm: invalid shard -1: is negative"},
		{"Confirm term", conf(s.Confirm(ctx, "m/1", "a", 0, 0)), "etcd: Confirm: invalid term 0: is 0"},
		{"Holdings canceled", hold(s.Holdings(canceled, "")), "context canceled"},
		{"Holdings config", hold(NewStore(c, "/g\x00").Holdings(ctx, "")), `etcd: invalid prefix "/g\x00": contains a zero byte`},
		{"Holdings space", hold(s.Holdings(ctx, "member")), `etcd: Holdings: invalid space "member": is reserved`},
		{"Holdings empty space", hold(s.Holdings(ctx, "")), `etcd: Holdings: invalid space "": is empty`},
	}
	for _, tt := range tests {
		if got := errText(tt.err); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, got, tt.want)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d requests sent, want 0: %q", n, rec.names())
	}
}

// TestATETC05LostNeverRevived checks ETC-120 with ETC-200 and ETC-250: a session not renewed for
// 5 s is lost, its lease and holder key gone while its term key stays, so the record still names
// the holder at its Version; the Store revokes the lease and from then on refuses every call of
// the holder with no request; a Store that never saw the holder finds no session key; another
// holder takes the shard at once. A session whose lease etcd lost, also between Acquire's read
// and its commit, is lost too. The acceptance test's steps were written from the issue's text:
// the original text is unavailable.
func TestATETC05LostNeverRevived(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	lease := e.sessionLease(t, "a/1")
	t1 := acquire(t, s, "a/1", "x", 0)
	e.wantKeys(t, "grant", "x", 0, rv(t1, "a/1"), lease, rv(t1, "a/1"))
	before := e.holding(t, "x", 0)

	time.Sleep(5 * time.Second)
	e.wantGone(t, "a/1", lease)
	e.wantKeys(t, "after 5 s", "x", 0, "", clientv3.NoLease, rv(t1, "a/1"))
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after 5 s = %+v, want %+v", got, before)
	}

	// The Store finds the session lost on its own clock and revokes the lease.
	rec.reset()
	_, err := s.Acquire(ctx, "a/1", "x", 1)
	wantLost(t, "Acquire", err, `etcd: session "a/1" lost: not renewed for 3s: tenure: session lost`)
	wantRequests(t, "Acquire", rec, "Lease.Revoke")
	if got := rec.requests()[0].lease; got != lease {
		t.Errorf("Acquire revoked lease %016x, want %016x", int64(got), int64(lease))
	}

	// Never revived: every later call of a/1 fails with no request.
	rec.reset()
	wantLost(t, "KeepAlive", s.KeepAlive(ctx, "a/1", T), `etcd: session "a/1" ended: tenure: session lost`)
	_, err = s.Acquire(ctx, "a/1", "x", 0)
	wantLost(t, "Acquire again", err, `etcd: session "a/1" ended: tenure: session lost`)
	_, err = s.Confirm(ctx, "a/1", "x", 0, t1)
	wantLost(t, "Confirm", err, `etcd: session "a/1" ended: tenure: session lost`)
	wantRequests(t, "ended", rec)

	// A Store that never saw a/1 reads no session key, and ends a/1 too.
	fc, frec := e.client(t)
	fresh := NewStore(fc, e.prefix)
	_, err = fresh.Acquire(ctx, "a/1", "x", 0)
	wantLost(t, "Acquire on a fresh Store", err, `etcd: session "a/1" lost: no session key: tenure: session lost`)
	wantRequests(t, "Acquire on a fresh Store", frec, "KV.Txn")
	frec.reset()
	_, err = fresh.Confirm(ctx, "a/1", "x", 0, t1)
	wantLost(t, "Confirm on a fresh Store", err, `etcd: session "a/1" ended: tenure: session lost`)
	wantRequests(t, "Confirm on a fresh Store", frec)
	_, err = NewStore(e.raw, e.prefix).Confirm(ctx, "a/1", "x", 0, t1)
	wantLost(t, "Confirm on another fresh Store", err, `etcd: session "a/1" lost: no session key: tenure: session lost`)

	// The term key stays, naming a/1 at its Version, and another holder takes the shard at once.
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after the refusals = %+v, want %+v", got, before)
	}
	hs, err := s.Holdings(ctx, "x")
	if err != nil || len(hs) != 1 || hs[0] != before {
		t.Errorf("Holdings(x) = %+v, %v, want [%+v]", hs, err, before)
	}
	keepAlive(t, s, "b/1", T)
	if t2 := acquire(t, s, "b/1", "x", 0); t2 <= t1 {
		t.Errorf("term after the takeover %d, want above %d", t2, t1)
	}

	// A session whose lease etcd revoked: the read finds no session key of its lease.
	keepAlive(t, s, "c/1", T)
	leaseC := e.sessionLease(t, "c/1")
	if _, err := e.raw.Revoke(ctx, leaseC); err != nil {
		t.Fatal(err)
	}
	rec.reset()
	_, err = s.Acquire(ctx, "c/1", "x", 1)
	wantLost(t, "Acquire after a revocation", err, fmt.Sprintf(`etcd: session "c/1" lost: lease %016x not found: tenure: session lost`, int64(leaseC)))
	wantRequests(t, "Acquire after a revocation", rec, "KV.Txn")

	// A lease revoked between Acquire's read and its commit: the commit fails, nothing is
	// written, and the holder ends.
	keepAlive(t, s, "d/1", T)
	leaseD := e.sessionLease(t, "d/1")
	rec.onRequest(func(r request) {
		if r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() {
			if _, err := e.raw.Revoke(context.Background(), leaseD); err != nil {
				t.Errorf("revoke: %v", err)
			}
		}
	})
	rec.reset()
	_, err = s.Acquire(ctx, "d/1", "x", 2)
	rec.onRequest(nil)
	wantLost(t, "Acquire with its lease revoked before the commit", err, fmt.Sprintf(`etcd: session "d/1" lost: lease %016x not found: tenure: session lost`, int64(leaseD)))
	wantRequests(t, "Acquire with its lease revoked before the commit", rec, "KV.Txn", "KV.Txn")
	e.wantKeys(t, "Acquire with its lease revoked before the commit", "x", 2, "", clientv3.NoLease, "")
	rec.reset()
	wantLost(t, "KeepAlive of d/1", s.KeepAlive(ctx, "d/1", T), `etcd: session "d/1" ended: tenure: session lost`)
	wantRequests(t, "KeepAlive of d/1", rec)
}

// TestATETC06ServerClock checks ETC-130 with ETC-200 and ETC-230: expiry is decided by the etcd
// leader's clock, whatever the Stores' clocks say. With one Store's clock an hour behind and
// another's an hour ahead, a stopped holder's shard is refused while its lease lives and granted
// within the lease's TTL + 2 s of its last renewal, and not before its TTL has passed. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATETC06ServerClock(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	cb, _ := e.client(t)
	ca, _ := e.client(t)
	behind, ahead := NewStore(cb, e.prefix), NewStore(ca, e.prefix)
	behind.now = func() time.Time { return time.Now().Add(-time.Hour) }
	ahead.now = func() time.Time { return time.Now().Add(time.Hour) }

	keepAlive(t, behind, "a/1", T)
	keepAlive(t, ahead, "b/1", T)
	ta := acquire(t, behind, "a/1", "x", 0)
	wantHeld(t, ahead, "b/1", 0, "a/1", T.RetryPeriod)
	lease := e.sessionLease(t, "a/1")

	// a/1 renews a last time, then stops; b/1 keeps renewing and tries every 100 ms.
	time.Sleep(time.Second)
	last := time.Now()
	keepAlive(t, behind, "a/1", T)
	_, granted := e.ttl(t, lease)
	ttl := time.Duration(granted) * time.Second
	renewed := time.Now()
	refusals := 0
	var tb core.Term
	for tb == 0 {
		if time.Since(renewed) >= T.RetryPeriod {
			keepAlive(t, ahead, "b/1", T)
			renewed = time.Now()
		}
		term, err := ahead.Acquire(ctx, "b/1", "x", 0)
		done := time.Now()
		var held *tenure.HeldError
		switch {
		case err == nil:
			tb = term
			if d := done.Sub(last); d < ttl || d > ttl+2*time.Second {
				t.Errorf("granted %v after a/1's last renewal, want within [%v, %v]", d, ttl, ttl+2*time.Second)
			}
		case errors.As(err, &held) && held.Holder == "a/1":
			refusals++
			if d := done.Sub(last); d > ttl+2*time.Second {
				t.Fatalf("refused %v after a/1's last renewal, want a grant within %v", d, ttl+2*time.Second)
			}
		default:
			t.Fatalf("Acquire(b/1) = %d, %v", term, err)
		}
		if tb == 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	keepAlive(t, ahead, "b/1", T)
	if refusals == 0 {
		t.Error("b/1 was never refused while a/1's lease lived")
	}
	if tb <= ta {
		t.Errorf("term after the takeover %d, want above %d", tb, ta)
	}
	e.wantGone(t, "a/1", lease)

	// The record names b/1 to both Stores, and a/1 is lost on its own Store's clock.
	for _, s := range []*Store{behind, ahead} {
		hs, err := s.Holdings(ctx, "x")
		if err != nil || len(hs) != 1 || hs[0].Holder != "b/1" || hs[0].Term != tb {
			t.Errorf("Holdings(x) = %+v, %v, want b/1 at %d", hs, err, tb)
		}
	}
	_, err := behind.Confirm(ctx, "a/1", "x", 0, ta)
	wantLost(t, "Confirm(a/1)", err, `etcd: session "a/1" lost: not renewed for 3s: tenure: session lost`)
	keepAlive(t, behind, "c/1", T)
	wantHeld(t, behind, "c/1", 0, "b/1", T.RetryPeriod)
}

// TestATETC07Terms checks ETC-220: a first term is the wall clock in milliseconds; every grant,
// also to the holder itself, takes a larger term; terms go on by one from a raw term ahead of
// the clock, in either key; and a record at the largest term fails with no write. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC07Terms(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	leaseB := e.sessionLease(t, "b/1")

	t0 := time.Now().UnixMilli()
	first := acquire(t, s, "a/1", "x", 0)
	t1 := time.Now().UnixMilli()
	if first < core.Term(t0) || first > core.Term(t1) {
		t.Fatalf("first term %d, want within [%d, %d]", first, t0, t1)
	}
	if again := acquire(t, s, "a/1", "x", 0); again <= first {
		t.Fatalf("term of a reacquire %d, want above %d", again, first)
	}

	// A raw term F ahead of the clock, in the term key alone: F + 1, F + 2 and, for another
	// holder after a Release, F + 3.
	const f = core.Term(1) << 60
	e.put(t, termKey(e.prefix, "x", 0), clearedValue(f))
	if got := acquire(t, s, "a/1", "x", 0); got != f+1 {
		t.Fatalf("term after a raw %d = %d, want %d", f, got, f+1)
	}
	if got := acquire(t, s, "a/1", "x", 0); got != f+2 {
		t.Fatalf("term of a reacquire = %d, want %d", got, f+2)
	}
	release(t, s, "a/1", "x", 0, f+2)
	if got := acquire(t, s, "b/1", "x", 0); got != f+3 {
		t.Fatalf("term after a release = %d, want %d", got, f+3)
	}
	e.wantKeys(t, "F + 3", "x", 0, rv(f+3, "b/1"), leaseB, rv(f+3, "b/1"))

	// A larger term in the holder key than in the term key counts too.
	e.put(t, holderKey(e.prefix, "x", 0), rv(2*f, "b/1"), clientv3.WithLease(leaseB))
	if got := acquire(t, s, "b/1", "x", 0); got != 2*f+1 {
		t.Fatalf("term after a raw holder key at %d = %d, want %d", 2*f, got, 2*f+1)
	}

	// The largest term, then overflow with no write; the session lives on.
	e.put(t, termKey(e.prefix, "x", 0), rv(math.MaxUint64-1, "b/1"))
	if got := acquire(t, s, "b/1", "x", 0); got != math.MaxUint64 {
		t.Fatalf("term = %d, want %d", got, uint64(math.MaxUint64))
	}
	before := e.holding(t, "x", 0)
	rec.reset()
	_, err := s.Acquire(ctx, "b/1", "x", 0)
	wantErr(t, "overflow", err, fmt.Sprintf("etcd: acquire %s: term overflow", holderKey(e.prefix, "x", 0)))
	wantRequests(t, "overflow", rec, "KV.Txn")
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after an overflow %+v, want %+v", got, before)
	}
	keepAlive(t, s, "b/1", T)
}

// TestATETC08HeldSessionless checks ETC-210 and ETC-230: Acquire decides on the holder key
// alone, so a raw holder key on a lease of its own, with no session key, is held, with the
// acquirer's RetryPeriod, until that lease is revoked; a holder key with no lease is held for
// good; and a holder key whose lease has under a second left is waited for. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC08HeldSessionless(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	leaseA := e.sessionLease(t, "a/1")

	g, err := e.raw.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	e.put(t, holderKey(e.prefix, "x", 0), rv(5, "z/1"), clientv3.WithLease(g.ID))
	e.put(t, termKey(e.prefix, "x", 0), rv(5, "z/1"))
	rec.reset()
	wantHeld(t, s, "a/1", 0, "z/1", T.RetryPeriod)
	wantRequests(t, "held", rec, "KV.Txn", "Lease.TimeToLive")
	if got := rec.requests()[1].lease; got != g.ID {
		t.Errorf("TimeToLive of lease %016x, want the holder key's %016x", int64(got), int64(g.ID))
	}
	half := T
	half.RetryPeriod /= 2
	keepAlive(t, s, "a/1", half)
	wantHeld(t, s, "a/1", 0, "z/1", half.RetryPeriod)
	hs, err := s.Holdings(ctx, "x")
	if err != nil || len(hs) != 1 || hs[0].Holder != "z/1" || hs[0].Term != 5 {
		t.Errorf("Holdings(x) = %+v, %v, want z/1 at 5", hs, err)
	}

	if _, err := e.raw.Revoke(ctx, g.ID); err != nil {
		t.Fatal(err)
	}
	term := acquire(t, s, "a/1", "x", 0)
	e.wantKeys(t, "after the revocation", "x", 0, rv(term, "a/1"), leaseA, rv(term, "a/1"))

	// A holder key with no lease: held, with no lease to ask about.
	e.put(t, holderKey(e.prefix, "x", 1), rv(3, "z/2"))
	rec.reset()
	wantHeld(t, s, "a/1", 1, "z/2", half.RetryPeriod)
	wantRequests(t, "held with no lease", rec, "KV.Txn")

	// A holder key whose lease has under a second left: Acquire waits for it to go.
	short, err := e.raw.Grant(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	e.put(t, holderKey(e.prefix, "x", 2), rv(4, "z/3"), clientv3.WithLease(short.ID))
	for {
		if ttl, _ := e.ttl(t, short.ID); ttl <= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	keepAlive(t, s, "a/1", T)
	rec.reset()
	start := time.Now()
	term = acquire(t, s, "a/1", "x", 2)
	if d := time.Since(start); d > expiryWait {
		t.Errorf("the grant took %v, want at most %v", d, expiryWait)
	}
	names := rec.names()
	if len(names) < 4 || names[0] != "KV.Txn" || names[1] != "Lease.TimeToLive" || names[len(names)-1] != "KV.Txn" {
		t.Errorf("waiting grant: requests %q, want a read, TimeToLive, ..., a commit", names)
	}
	e.wantKeys(t, "after the wait", "x", 2, rv(term, "a/1"), leaseA, rv(term, "a/1"))
}

// TestATETC09Conflicts checks ETC-200: a grant commits only when neither key of the record
// changed since it was read. A term-key write injected before each commit makes Acquire give up
// after exactly 3 commits, writing nothing of its own; a holder key injected before the commit
// makes Acquire decide again from the failed commit's results and refuse; and of holders racing
// for a shard from two Stores, exactly one is granted, in each of 20 rounds. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC09Conflicts(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)

	injected := e.injectBeforeCommit(t, rec, termKey(e.prefix, "x", 0), rv(7, "z/1"))
	rec.reset()
	_, err := s.Acquire(ctx, "a/1", "x", 0)
	rec.onRequest(nil)
	wantErr(t, "conflicts", err, fmt.Sprintf("etcd: acquire %s: 3 conflicting transactions", holderKey(e.prefix, "x", 0)))
	wantRequests(t, "conflicts", rec, "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn")
	if n := injected(); n != 3 {
		t.Errorf("%d term-key writes injected, want 3", n)
	}
	e.wantKeys(t, "conflicts", "x", 0, "", clientv3.NoLease, rv(7, "z/1"))
	keepAlive(t, s, "a/1", T)
	if term := acquire(t, s, "a/1", "x", 0); term <= 7 {
		t.Errorf("term after the conflicts %d, want above 7", term)
	}

	// A holder key of another holder appears before the commit: the failed commit's results
	// show it, and Acquire refuses.
	keepAlive(t, s, "b/1", T)
	leaseB := e.sessionLease(t, "b/1")
	once := sync.Once{}
	rec.onRequest(func(r request) {
		if r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() {
			once.Do(func() {
				e.put(t, holderKey(e.prefix, "x", 1), rv(9, "b/1"), clientv3.WithLease(leaseB))
				e.put(t, termKey(e.prefix, "x", 1), rv(9, "b/1"))
			})
		}
	})
	rec.reset()
	wantHeld(t, s, "a/1", 1, "b/1", T.RetryPeriod)
	rec.onRequest(nil)
	wantRequests(t, "decided again", rec, "KV.Txn", "KV.Txn", "Lease.TimeToLive")
	e.wantKeys(t, "decided again", "x", 1, rv(9, "b/1"), leaseB, rv(9, "b/1"))

	// Races: in each round four holders on two Stores race for a fresh shard.
	pc, _ := e.client(t)
	peer := NewStore(pc, e.prefix)
	holders := []string{"r0/1", "r1/1", "r2/1", "r3/1"}
	stores := []*Store{s, peer, s, peer}
	for i, h := range holders {
		keepAlive(t, stores[i], h, T)
	}
	for round := range 20 {
		var wg sync.WaitGroup
		terms := make([]core.Term, len(holders))
		errs := make([]error, len(holders))
		start := make(chan struct{})
		for i, h := range holders {
			wg.Go(func() {
				<-start
				terms[i], errs[i] = stores[i].Acquire(ctx, h, "race", round)
			})
		}
		close(start)
		wg.Wait()
		got := e.holding(t, "race", round)
		winners := 0
		for i, h := range holders {
			var held *tenure.HeldError
			switch {
			case errs[i] == nil:
				winners++
				if got.Holder != h || got.Term != terms[i] {
					t.Fatalf("round %d: %s won term %d, record %+v", round, h, terms[i], got)
				}
			case errors.As(errs[i], &held) && held.Holder == got.Holder:
			default:
				t.Fatalf("round %d: Acquire(%s) = %v, want a grant or held by %s", round, h, errs[i], got.Holder)
			}
		}
		if winners != 1 {
			t.Fatalf("round %d: %d winners, want 1", round, winners)
		}
	}
}

// TestATETC10Release checks ETC-240: Release clears the holder of a record that names the holder
// at the term, with one transaction that keeps the term in the term key and deletes the holder
// key, so the shard is free at once; it leaves any other record, or none, as it is and returns
// nil, without looking at sessions. The acceptance test's steps were written from the issue's
// text: the original text is unavailable.
func TestATETC10Release(t *testing.T) {
	e := newEtcd(t)
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	leaseA := e.sessionLease(t, "a/1")
	t1 := acquire(t, s, "a/1", "x", 0)
	r1 := e.holding(t, "x", 0)

	// Records that do not match: left as they are, one transaction each.
	rec.reset()
	release(t, s, "a/1", "x", 0, t1+1)
	release(t, s, "a/1", "x", 0, t1-1)
	release(t, s, "b/1", "x", 0, t1)
	release(t, s, "a/2", "x", 0, t1)
	release(t, s, "a/1", "x", 7, t1)
	wantRequests(t, "no match", rec, "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn")
	if got := e.holding(t, "x", 0); got != r1 {
		t.Errorf("record after non-matching releases %+v, want %+v", got, r1)
	}
	e.wantKeys(t, "no match", "x", 0, rv(t1, "a/1"), leaseA, rv(t1, "a/1"))
	e.wantKeys(t, "absent", "x", 7, "", clientv3.NoLease, "")

	// A match by a live holder: the holder key goes, the term stays, and the shard is free.
	tb := acquire(t, s, "b/1", "y", 0)
	before := e.holding(t, "y", 0)
	rec.reset()
	release(t, s, "b/1", "y", 0, tb)
	wantRequests(t, "match", rec, "KV.Txn")
	e.wantKeys(t, "match", "y", 0, "", clientv3.NoLease, clearedValue(tb))
	after := e.holding(t, "y", 0)
	if after.Holder != "" || after.Term != tb || after.Version <= before.Version {
		t.Errorf("record after Release %+v, want no holder, term %d, a version above %d", after, tb, before.Version)
	}
	keepAlive(t, s, "c/1", T)
	if got := acquire(t, s, "c/1", "y", 0); got <= tb {
		t.Errorf("term after a release %d, want above %d", got, tb)
	}

	// Release does not look at sessions: a/1, replaced by a/2 in another Store, releases.
	co, _ := e.client(t)
	keepAlive(t, NewStore(co, e.prefix), "a/2", T)
	e.wantKeys(t, "a/1 replaced", "x", 0, "", clientv3.NoLease, rv(t1, "a/1"))
	rec.reset()
	release(t, s, "a/1", "x", 0, t1)
	wantRequests(t, "release by an ended holder", rec, "KV.Txn")
	r2 := e.holding(t, "x", 0)
	if r2.Holder != "" || r2.Term != t1 || r2.Version <= r1.Version {
		t.Errorf("record after Release %+v, want no holder, term %d, a version above %d", r2, t1, r1.Version)
	}
	e.wantKeys(t, "release by an ended holder", "x", 0, "", clientv3.NoLease, clearedValue(t1))
	release(t, s, "a/1", "x", 0, t1)
	if got := e.holding(t, "x", 0); got != r2 {
		t.Errorf("record after a second Release %+v, want %+v", got, r2)
	}
}

// TestATETC11Holdings checks ETC-250 and ETC-260: Holdings lists every record of the space under
// the Store's prefix with one read, also those with no holder, sorted by shard, with the holder
// a record names whether or not its lease lives, the larger term and the larger mod revision of
// its two keys; it ignores keys outside the layout, returns nil for a space with no records and
// fails on a malformed value. The acceptance test's steps were written from the issue's text:
// the original text is unavailable.
func TestATETC11Holdings(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	o := newEtcd(t)
	other := NewStore(o.raw, o.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	keepAlive(t, other, "a/1", T)
	ta10 := acquire(t, s, "a/1", "x", 10)
	tb2 := acquire(t, s, "b/1", "x", 2)
	ta0 := acquire(t, s, "a/1", "x", 0)
	acquire(t, s, "a/1", "y", 1)
	acquire(t, other, "a/1", "x", 3)
	release(t, s, "a/1", "x", 0, ta0)
	// b/1 ends: a new incarnation revokes its lease and its holder key goes.
	keepAlive(t, s, "b/2", T)
	e.put(t, holderKey(e.prefix, "x", 0)+"/split", "zzz")
	e.put(t, spacePrefix(e.prefix, "x")+"junk", "zzz")

	rec.reset()
	got, err := s.Holdings(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "Holdings", rec, "KV.Get")
	want := []tenure.Holding{
		{Space: "x", Shard: 0, Holder: "", Term: ta0},
		{Space: "x", Shard: 2, Holder: "b/1", Term: tb2},
		{Space: "x", Shard: 10, Holder: "a/1", Term: ta10},
	}
	for i := range got {
		if i < len(want) {
			want[i].Version = got[i].Version
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Holdings(x) = %+v, want %+v", got, want)
	}
	if got[0].Version <= got[1].Version || got[1].Version <= got[2].Version {
		t.Errorf("versions %d, %d, %d do not follow the writes' order", got[0].Version, got[1].Version, got[2].Version)
	}
	for i, shard := range []int{0, 2, 10} {
		if r := e.holding(t, "x", shard); r != got[i] {
			t.Errorf("Holdings(x)[%d] = %+v, want %+v from the raw keys", i, got[i], r)
		}
	}
	if v := e.get(t, termKey(e.prefix, "x", 2)).ModRevision; got[1].Version != uint64(v) { //nolint:gosec // G115: a mod revision is positive.
		t.Errorf("version of x/2 = %d, want its term key's mod revision %d", got[1].Version, v)
	}

	// The slice is the caller's own.
	got[0].Holder = "zz/1"
	if again, err := s.Holdings(ctx, "x"); err != nil || again[0].Holder != "" {
		t.Errorf("Holdings(x) after changing the returned slice = %+v, %v", again, err)
	}
	none, err := s.Holdings(ctx, "z")
	if err != nil || none != nil {
		t.Errorf("Holdings(z) = %v, %v, want nil, nil", none, err)
	}

	// A malformed value fails.
	bad := termKey(e.prefix, "x", 5)
	e.put(t, bad, "05 a/1")
	_, err = s.Holdings(ctx, "x")
	wantErr(t, "malformed", err, fmt.Sprintf(`etcd: key %s: invalid value "05 a/1"`, bad))
	e.put(t, bad, "6 a/1")
	e.put(t, holderKey(e.prefix, "x", 5), "6")
	_, err = s.Holdings(ctx, "x")
	wantErr(t, "malformed holder key", err, fmt.Sprintf(`etcd: key %s: invalid value "6"`, holderKey(e.prefix, "x", 5)))
}

// TestATETC23ConfirmVersions checks ETC-250 and ETC-260: every write to a record takes a Version
// above every earlier one, of any record; Confirm reads the record in one transaction with no
// write, as Holdings shows it; an absent record reads as Holding{Space, Shard}; renewals over
// 5 s change no Version; and Confirm needs the caller's live session. Its watch clause: a
// WatchHolders channel opened first sends each write as the record Holdings then shows, Version
// included, and nothing for Confirm, renewals, or the revocation of a holder's lease when another
// incarnation opens. The acceptance test's steps were written from the issue's text: the original
// text is unavailable.
func TestATETC23ConfirmVersions(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	ch := watchHolders(t, s, ctx)
	var last uint64
	step := func(what, space string, shard int) tenure.Holding {
		t.Helper()
		h := e.holding(t, space, shard)
		if h.Version <= last {
			t.Fatalf("%s: version %d, want above %d", what, h.Version, last)
		}
		last = h.Version
		nextHolding(t, what+": watch", ch, h)
		return h
	}
	t1 := acquire(t, s, "a/1", "x", 0)
	step("grant", "x", 0)
	acquire(t, s, "b/1", "y", 0)
	step("grant of another record", "y", 0)
	t2 := acquire(t, s, "a/1", "x", 0)
	step("reacquire", "x", 0)
	release(t, s, "a/1", "x", 0, t2)
	released := step("release", "x", 0)
	t3 := acquire(t, s, "b/1", "x", 0)
	held := step("grant after a release", "x", 0)
	keepAlive(t, s, "c/1", T)
	tc := acquire(t, s, "c/1", "z", 4)
	step("grant before a close", "z", 4)
	if err := s.CloseSession(ctx, "c/1"); err != nil {
		t.Fatal(err)
	}
	closed := step("close", "z", 4)
	if closed.Holder != "" || closed.Term != tc {
		t.Errorf("record after CloseSession %+v, want no holder at term %d", closed, tc)
	}

	rec.reset()
	got, err := s.Confirm(ctx, "a/1", "x", 0, t1)
	if err != nil {
		t.Fatal(err)
	}
	if got != held || got.Holder != "b/1" || got.Term != t3 || got.Version <= released.Version {
		t.Fatalf("Confirm = %+v, want %+v", got, held)
	}
	wantRequests(t, "Confirm", rec, "KV.Txn")
	if r := rec.requests()[0]; len(r.cmps) != 0 || len(r.then) != 3 || len(r.els) != 0 {
		t.Errorf("Confirm sent a transaction of %d comparisons, %d and %d operations, want 0, 3 and 0", len(r.cmps), len(r.then), len(r.els))
	} else {
		for _, op := range r.then {
			if !op.IsGet() {
				t.Errorf("Confirm's transaction has an operation on %s that is not a read", op.KeyBytes())
			}
		}
	}
	if after := e.holding(t, "x", 0); after != held {
		t.Errorf("record after Confirm %+v, want %+v", after, held)
	}
	absent, err := s.Confirm(ctx, "a/1", "x", 9, 1)
	if err != nil || absent != (tenure.Holding{Space: "x", Shard: 9}) {
		t.Errorf("Confirm of an absent record = %+v, %v, want {x 9}", absent, err)
	}

	// Renewals over 5 s change no Version.
	hs, err := s.Holdings(ctx, "x")
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		time.Sleep(T.RetryPeriod)
		keepAlive(t, s, "a/1", T)
		keepAlive(t, s, "b/1", T)
	}
	if again, err := s.Holdings(ctx, "x"); err != nil || !reflect.DeepEqual(again, hs) {
		t.Errorf("Holdings(x) after 5 s of renewals = %+v, %v, want %+v", again, err, hs)
	}
	if got, err := s.Confirm(ctx, "b/1", "x", 0, t3); err != nil || got != held {
		t.Errorf("Confirm after 5 s of renewals = %+v, %v, want %+v", got, err, held)
	}

	// Confirm needs the caller's live session.
	_, err = s.Confirm(ctx, "n/1", "x", 0, 1)
	wantLost(t, "Confirm(n/1)", err, `etcd: session "n/1" lost: no session key: tenure: session lost`)
	leaseB := e.sessionLease(t, "b/1")
	co, _ := e.client(t)
	keepAlive(t, NewStore(co, e.prefix), "b/2", T)
	rec.reset()
	_, err = s.Confirm(ctx, "b/1", "x", 0, t3)
	wantLost(t, "Confirm(b/1) after b/2 opened", err, fmt.Sprintf(`etcd: session "b/1" lost: lease %016x not found: tenure: session lost`, int64(leaseB)))
	wantRequests(t, "Confirm(b/1) after b/2 opened", rec, "KV.Txn")
	rec.reset()
	_, err = s.Confirm(ctx, "b/1", "x", 0, t3)
	wantLost(t, "Confirm(b/1) again", err, `etcd: session "b/1" ended: tenure: session lost`)
	wantRequests(t, "Confirm(b/1) again", rec)
	if after := e.holding(t, "x", 0); after != held {
		t.Errorf("record after b/1's loss %+v, want %+v", after, held)
	}

	// The watch sent nothing for Confirm, the renewals and b/1's revoked lease: its next value
	// is the next write.
	acquire(t, s, "a/1", "x", 8)
	step("grant after Confirm and renewals", "x", 8)
}

// TestAcquireAdoptsSession checks ETC-110's adoption: a Store that never saw a holder whose
// session another Store opened uses the lease of the holder's session key, for Acquire and
// Confirm, with the default RetryPeriod, and renews that lease at the holder's next KeepAlive.
func TestAcquireAdoptsSession(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	co, _ := e.client(t)
	opener := NewStore(co, e.prefix)
	keepAlive(t, opener, "a/1", T)
	keepAlive(t, opener, "b/1", T)
	lease := e.sessionLease(t, "a/1")
	tb := acquire(t, opener, "b/1", "x", 1)

	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	term := acquire(t, s, "a/1", "x", 0)
	wantRequests(t, "adopting Acquire", rec, "KV.Txn", "KV.Txn")
	e.wantKeys(t, "adopting Acquire", "x", 0, rv(term, "a/1"), lease, rv(term, "a/1"))
	wantHeld(t, s, "a/1", 1, "b/1", core.DefaultTiming.RetryPeriod)
	if got, err := s.Confirm(ctx, "a/1", "x", 1, 1); err != nil || got.Holder != "b/1" || got.Term != tb {
		t.Errorf("Confirm(a/1) = %+v, %v, want b/1 at %d", got, err, tb)
	}
	if got, err := NewStore(e.raw, e.prefix).Confirm(ctx, "b/1", "x", 0, 1); err != nil || got.Holder != "a/1" || got.Term != term {
		t.Errorf("Confirm(b/1) on another Store = %+v, %v, want a/1 at %d", got, err, term)
	}

	rec.reset()
	keepAlive(t, s, "a/1", T)
	wantRequests(t, "renewal of an adopted session", rec, "Lease.KeepAliveOnce")
	if got := rec.requests()[0].lease; got != lease {
		t.Errorf("renewed lease %016x, want %016x", int64(got), int64(lease))
	}
	wantHeld(t, s, "a/1", 1, "b/1", T.RetryPeriod)
}

// TestConfirmClearedRecords checks ETC-250 and ETC-260 on records whose holder key is gone:
// Confirm reads the term key too, so a released record reads with no holder at its term, and a
// record whose holder's lease ended still names that holder, each as Holdings shows it; and a
// session key with no lease is no session to adopt.
func TestConfirmClearedRecords(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, _ := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	ta := acquire(t, s, "a/1", "x", 0)
	release(t, s, "a/1", "x", 0, ta)
	tb := acquire(t, s, "b/1", "x", 1)
	if _, err := e.raw.Revoke(ctx, e.sessionLease(t, "b/1")); err != nil {
		t.Fatal(err)
	}
	e.wantKeys(t, "cleared", "x", 0, "", clientv3.NoLease, clearedValue(ta))
	e.wantKeys(t, "expired", "x", 1, "", clientv3.NoLease, rv(tb, "b/1"))
	hs, err := s.Holdings(ctx, "x")
	if err != nil || len(hs) != 2 {
		t.Fatalf("Holdings(x) = %+v, %v, want two records", hs, err)
	}
	for i, want := range []tenure.Holding{
		{Space: "x", Shard: 0, Holder: "", Term: ta, Version: hs[0].Version},
		{Space: "x", Shard: 1, Holder: "b/1", Term: tb, Version: hs[1].Version},
	} {
		if hs[i] != want || want.Version == 0 {
			t.Errorf("Holdings(x)[%d] = %+v, want %+v with a version", i, hs[i], want)
		}
		if got, err := s.Confirm(ctx, "a/1", "x", want.Shard, 1); err != nil || got != hs[i] {
			t.Errorf("Confirm(a/1, x, %d) = %+v, %v, want %+v", want.Shard, got, err, hs[i])
		}
	}

	// A session key with no lease: no session.
	e.put(t, sessionKey(e.prefix, "n/1"), sessionValue)
	_, err = NewStore(e.raw, e.prefix).Acquire(ctx, "n/1", "x", 2)
	wantLost(t, "Acquire with a session key of no lease", err, `etcd: session "n/1" lost: no session key: tenure: session lost`)
	_, err = NewStore(e.raw, e.prefix).Confirm(ctx, "n/1", "x", 0, 1)
	wantLost(t, "Confirm with a session key of no lease", err, `etcd: session "n/1" lost: no session key: tenure: session lost`)
	e.wantKeys(t, "no session", "x", 2, "", clientv3.NoLease, "")
}

// zeroTTL wraps a Lease so that TimeToLive reports every lease etcd has with a TTL of 0, as etcd
// reports a lease with under a second left, and then calls after, when set, with the number of
// such reports so far.
type zeroTTL struct {
	clientv3.Lease
	reports atomic.Int64
	after   func(n int64)
}

func (l *zeroTTL) TimeToLive(ctx context.Context, id clientv3.LeaseID, opts ...clientv3.LeaseOption) (*clientv3.LeaseTimeToLiveResponse, error) {
	resp, err := l.Lease.TimeToLive(ctx, id, opts...)
	if err != nil || resp.TTL < 0 {
		return resp, err
	}
	resp.TTL = 0
	if n := l.reports.Add(1); l.after != nil {
		l.after(n)
	}
	return resp, nil
}

// TestAcquireCommitRaces checks ETC-200 against writes that land between Acquire's read and its
// commit, and ETC-110's adoption against changes to the Store's own state during the read: a
// holder key alone, with the term key unchanged, fails the commit, and Acquire refuses on the
// failed commit's results; a known session whose key has another lease is lost with no commit
// and no revocation of that other lease; an adoption yields to an end of the holder, and agrees
// with an open of the same lease, during its read.
func TestAcquireCommitRaces(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	isCommit := func(r request) bool { return r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() }

	// A holder key of another holder, on a lease of its own, appears alone before the commit.
	g, err := e.raw.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	rec.onRequest(func(r request) {
		if isCommit(r) {
			rec.onRequest(nil)
			e.put(t, holderKey(e.prefix, "x", 0), rv(5, "z/1"), clientv3.WithLease(g.ID))
		}
	})
	rec.reset()
	wantHeld(t, s, "a/1", 0, "z/1", T.RetryPeriod)
	wantRequests(t, "holder key alone", rec, "KV.Txn", "KV.Txn", "Lease.TimeToLive")
	e.wantKeys(t, "holder key alone", "x", 0, rv(5, "z/1"), g.ID, "")

	// b/1's lease ends and another Store opens b/1 anew: the key has another lease.
	keepAlive(t, s, "b/1", T)
	leaseB := e.sessionLease(t, "b/1")
	if _, err := e.raw.Revoke(ctx, leaseB); err != nil {
		t.Fatal(err)
	}
	co, _ := e.client(t)
	o := NewStore(co, e.prefix)
	keepAlive(t, o, "b/1", T)
	newB := e.sessionLease(t, "b/1")
	rec.reset()
	_, err = s.Acquire(ctx, "b/1", "x", 1)
	wantLost(t, "session key on another lease", err, fmt.Sprintf(`etcd: session "b/1" lost: lease %016x not found: tenure: session lost`, int64(leaseB)))
	wantRequests(t, "session key on another lease", rec, "KV.Txn")
	e.wantKeys(t, "session key on another lease", "x", 1, "", clientv3.NoLease, "")
	if ttl, _ := e.ttl(t, newB); ttl <= 0 {
		t.Errorf("the other Store's lease of b/1 has TTL %d, want it alive", ttl)
	}
	keepAlive(t, o, "b/1", T)

	// The holder ends here while an adopting Acquire reads: it stays ended.
	keepAlive(t, o, "c/1", T)
	ca, arec := e.client(t)
	adopter := NewStore(ca, e.prefix)
	arec.onRequest(func(request) {
		arec.onRequest(nil)
		adopter.end("c/1")
	})
	_, err = adopter.Acquire(ctx, "c/1", "x", 2)
	wantLost(t, "ended during the adoption", err, `etcd: session "c/1" ended: tenure: session lost`)
	wantRequests(t, "ended during the adoption", arec, "KV.Txn")
	e.wantKeys(t, "ended during the adoption", "x", 2, "", clientv3.NoLease, "")

	// The holder opens here, adopting the same lease, while an adopting Acquire reads: granted.
	keepAlive(t, o, "d/1", T)
	leaseD := e.sessionLease(t, "d/1")
	arec.onRequest(func(request) {
		arec.onRequest(nil)
		keepAlive(t, adopter, "d/1", T)
	})
	term := acquire(t, adopter, "d/1", "x", 3)
	e.wantKeys(t, "opened during the adoption", "x", 3, rv(term, "d/1"), leaseD, rv(term, "d/1"))
	wantHeld(t, adopter, "d/1", 0, "z/1", T.RetryPeriod)
}

// TestAcquireExpiryWait checks ETC-230's bounds with a Lease whose TimeToLive reports every lease
// with a TTL of 0: the wait ends after at most 2 s with the refusal, never a grant, reading every
// 100 ms; it returns ctx's error as soon as ctx ends, with no further request; and every round
// runs the local check again, so a holder whose LeaseDuration passes while it waits is lost.
func TestAcquireExpiryWait(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	ttl := &zeroTTL{Lease: c.Lease}
	c.Lease = ttl
	var offset atomic.Int64
	s := NewStore(c, e.prefix)
	s.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	keepAlive(t, s, "a/1", T)
	g, err := e.raw.Grant(ctx, 30)
	if err != nil {
		t.Fatal(err)
	}
	e.put(t, holderKey(e.prefix, "x", 0), rv(5, "z/1"), clientv3.WithLease(g.ID))
	e.put(t, termKey(e.prefix, "x", 0), rv(5, "z/1"))
	before := e.holding(t, "x", 0)

	// Bounded: refused after at most 2 s, having read again every 100 ms.
	rec.reset()
	start := time.Now()
	wantHeld(t, s, "a/1", 0, "z/1", T.RetryPeriod)
	if d := time.Since(start); d < expiryWait-2*expiryPoll || d > expiryWait+time.Second {
		t.Errorf("the refusal came after %v, want about %v", d, expiryWait)
	}
	names := rec.names()
	if n := len(names); n < 24 || n > 2*int(expiryWait/expiryPoll) {
		t.Errorf("%d requests while waiting, want a read and a TimeToLive every %v for %v: %q", n, expiryPoll, expiryWait, names)
	}
	for i, name := range names {
		if want := []string{"KV.Txn", "Lease.TimeToLive"}[i%2]; name != want {
			t.Errorf("request %d is %s, want %s: %q", i, name, want, names)
			break
		}
	}
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after the wait %+v, want %+v", got, before)
	}
	keepAlive(t, s, "a/1", T)

	// ctx ends while Acquire waits: its error at once, with no further request.
	callCtx, cancel := context.WithCancel(ctx)
	ttl.reports.Store(0)
	ttl.after = func(n int64) {
		if n == 2 {
			cancel()
		}
	}
	rec.reset()
	_, err = s.Acquire(callCtx, "a/1", "x", 0)
	ttl.after = nil
	cancel()
	wantErr(t, "canceled while waiting", err, "context canceled")
	wantRequests(t, "canceled while waiting", rec, "KV.Txn", "Lease.TimeToLive", "KV.Txn", "Lease.TimeToLive")

	// a/1's LeaseDuration passes on the Store's clock while it waits: lost in the next round.
	keepAlive(t, s, "a/1", T)
	lease := e.sessionLease(t, "a/1")
	ttl.after = func(int64) { offset.Store(int64(T.LeaseDuration)) }
	rec.reset()
	_, err = s.Acquire(ctx, "a/1", "x", 0)
	ttl.after = nil
	wantLost(t, "lost while waiting", err, `etcd: session "a/1" lost: not renewed for 3s: tenure: session lost`)
	wantRequests(t, "lost while waiting", rec, "KV.Txn", "Lease.TimeToLive", "Lease.Revoke")
	e.wantGone(t, "a/1", lease)
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after the loss %+v, want %+v", got, before)
	}
}
