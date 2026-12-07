// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// tiny is a valid Timing whose sessions expire within a race round.
var tiny = core.Timing{
	LeaseDuration: 200 * time.Millisecond,
	RenewDeadline: 150 * time.Millisecond,
	RetryPeriod:   100 * time.Millisecond,
	SlotGrace:     200 * time.Millisecond,
}

// jitter returns a random duration in [0, d).
func jitter(d time.Duration) time.Duration {
	return time.Duration(rand.Int64N(int64(d))) //nolint:gosec // G404: a test's timing jitter.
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

// wantHeld checks that Acquire of shard x/0 refuses holder with a *tenure.HeldError naming by.
func wantHeld(t testing.TB, s *Store, holder, by string, retry time.Duration) {
	t.Helper()
	const space, shard = "x", 0
	term, err := s.Acquire(t.Context(), holder, space, shard)
	var held *tenure.HeldError
	if term != 0 || !errors.As(err, &held) || *held != (tenure.HeldError{Holder: by, RetryAfter: retry}) {
		t.Fatalf("Acquire(%q, %q, %d) = %d, %s, want 0, %v", holder, space, shard, term, errText(err),
			&tenure.HeldError{Holder: by, RetryAfter: retry})
	}
}

// record reads the record of space and shard in group g through the raw *sql.DB; ok is false
// when there is none.
func (d *testDB) record(t testing.TB, g, space string, shard int) (h tenure.Holding, ok bool) {
	t.Helper()
	var term, version int64
	err := d.raw.QueryRowContext(context.Background(),
		"SELECT holder, term, version FROM tenure_shards WHERE grp = $1 AND space = $2 AND shard = $3", g, space, shard).
		Scan(&h.Holder, &term, &version)
	if err != nil {
		if strings.Contains(err.Error(), "no rows") {
			return tenure.Holding{}, false
		}
		t.Fatal(err)
	}
	h.Space, h.Shard, h.Term, h.Version = space, shard, unsigned(term), uint64(unsigned(version))
	return h, true
}

// TestATPGS03ReleaseHolder checks the holder part of PGS-040 for Release and the other record
// methods: each checks its arguments in parameter order, after the context and the
// configuration error, and runs no statement when one fails. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS03ReleaseHolder(t *testing.T) {
	db, rec := offlineDB(t)
	s := NewStore(db, "g")
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	conf := func(h tenure.Holding, err error) error { return err }
	acq := func(_ core.Term, err error) error { return err }
	hold := func(_ []tenure.Holding, err error) error { return err }
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"Release canceled", s.Release(canceled, "", "", -1, 0), "context canceled"},
		{"Release config", NewStore(nil, "g").Release(ctx, "", "", -1, 0), "postgres: nil database"},
		{"Release holder", s.Release(ctx, "", "a/b", -1, 0), `postgres: Release: invalid holder "": is empty`},
		{"Release holder slash", s.Release(ctx, "/1", "a", 0, 1), `postgres: Release: invalid holder "/1": member ID "" is empty`},
		{"Release space", s.Release(ctx, "m/1", "a/b", -1, 0), `postgres: Release: invalid space "a/b": contains "/"`},
		{"Release reserved", s.Release(ctx, "m/1", "slots", 0, 1), `postgres: Release: invalid space "slots": is reserved`},
		{"Release shard", s.Release(ctx, "m/1", "a", -1, 0), "postgres: Release: invalid shard -1: is negative"},
		{"Release term", s.Release(ctx, "m/1", "a", 0, 0), "postgres: Release: invalid term 0: is 0"},
		{"Release huge term", s.Release(ctx, "m/1", "a", 0, math.MaxInt64+1), ""},
		{"Acquire canceled", acq(s.Acquire(canceled, "", "", -1)), "context canceled"},
		{"Acquire holder", acq(s.Acquire(ctx, "m\x00", "", -1)), `postgres: Acquire: invalid holder "m\x00": contains a zero byte`},
		{"Acquire space", acq(s.Acquire(ctx, "m/1", "", -1)), `postgres: Acquire: invalid space "": is empty`},
		{"Acquire shard", acq(s.Acquire(ctx, "m/1", "a", -2)), "postgres: Acquire: invalid shard -2: is negative"},
		{"Confirm holder", conf(s.Confirm(ctx, "", "a", 0, 1)), `postgres: Confirm: invalid holder "": is empty`},
		{"Confirm term", conf(s.Confirm(ctx, "m/1", "a", 0, 0)), "postgres: Confirm: invalid term 0: is 0"},
		{"Holdings canceled", hold(s.Holdings(canceled, "")), "context canceled"},
		{"Holdings space", hold(s.Holdings(ctx, "member")), `postgres: Holdings: invalid space "member": is reserved`},
	}
	for _, tt := range tests {
		want := tt.want
		if want == "" {
			want = "nil"
		}
		if got := errText(tt.err); got != want {
			t.Errorf("%s = %s, want %s", tt.name, got, want)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d statements ran, want 0: %v", n, rec.statements())
	}
}

// TestATPGS05NewIncarnation checks PGS-210 with PGS-320: a new incarnation of a member ends the
// old one's session at once, so another holder takes the old one's shard without waiting, and the
// old incarnation can no longer acquire. The acceptance test's steps were written from the
// issue's text: the original text is unavailable.
func TestATPGS05NewIncarnation(t *testing.T) {
	d := newDB(t)
	g := group()
	s1, _ := d.store(t, g)
	s2, _ := d.store(t, g)
	keepAlive(t, s1, "a/1", T)
	keepAlive(t, s2, "b/1", T)
	t1 := acquire(t, s1, "a/1", "x", 0)
	wantHeld(t, s2, "b/1", "a/1", T.RetryPeriod)

	keepAlive(t, s2, "a/2", T)
	t2 := acquire(t, s2, "b/1", "x", 0)
	if t2 <= t1 {
		t.Fatalf("term after takeover %d, want above %d", t2, t1)
	}
	_, err := s1.Acquire(t.Context(), "a/1", "x", 1)
	wantLost(t, "Acquire(a/1)", err, `postgres: session "a/1" lost: session expired: tenure: session lost`)
	_, err = s1.Acquire(t.Context(), "a/1", "x", 1)
	wantLost(t, "Acquire(a/1) again", err, `postgres: session "a/1" ended: tenure: session lost`)
	wantHeld(t, s2, "a/2", "b/1", T.RetryPeriod)
}

// TestATPGS06DatabaseClock checks PGS-100 and PGS-300: expiry is decided by now() of the
// database, not by a Store's clock. A Store whose clock runs an hour ahead or behind still finds
// a live holder live, and a holder whose session has expired by the database's clock loses its
// shard to another holder, whatever the Stores' clocks say. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS06DatabaseClock(t *testing.T) {
	d := newDB(t)
	g := group()
	ahead, _ := d.store(t, g)
	ahead.now = func() time.Time { return time.Now().Add(time.Hour) }
	behind, _ := d.store(t, g)
	behind.now = func() time.Time { return time.Now().Add(-time.Hour) }

	keepAlive(t, behind, "a/1", short)
	keepAlive(t, ahead, "b/1", T)
	ta := acquire(t, behind, "a/1", "x", 0)
	wantHeld(t, ahead, "b/1", "a/1", T.RetryPeriod)

	// The database's clock passes a/1's expiry; a/1 did not renew.
	r, _ := d.sessionRow(t, g, "a/1")
	time.Sleep(short.LeaseDuration + 50*time.Millisecond)
	var passed bool
	if err := d.raw.QueryRowContext(t.Context(), "SELECT now() >= to_timestamp($1::bigint / 1000.0)", r.expiresAt).Scan(&passed); err != nil || !passed {
		t.Fatalf("the database's clock has not passed a/1's expiry: %v, %v", passed, err)
	}
	tb := acquire(t, ahead, "b/1", "x", 0)
	if tb <= ta {
		t.Fatalf("term %d after takeover, want above %d", tb, ta)
	}
	// The term follows the acquirer's wall clock: an hour ahead.
	if ms := time.Now().Add(time.Hour - time.Minute).UnixMilli(); tb < core.Term(ms) {
		t.Fatalf("term %d, want at least %d (the acquirer's clock is an hour ahead)", tb, ms)
	}
	// b/1's own session is live by the database's clock while the behind Store's clock would call
	// it long expired.
	keepAlive(t, behind, "c/1", T)
	wantHeld(t, behind, "c/1", "b/1", T.RetryPeriod)
}

// TestATPGS07Revival checks that an expired session is never revived (PGS-220, PGS-320): after
// expiry by the database's clock, neither KeepAlive nor Acquire of the holder succeeds, in its
// own Store or in a fresh one, and its row stays as it was; another holder takes its shard, and a
// new incarnation of its member opens fine. The issue says a late renewal revives a session;
// tenure.Store's contract and storetest's Session/LateRenewal say it does not, and this test
// follows them. The acceptance test's steps were written from the issue's text: the original text
// is unavailable.
func TestATPGS07Revival(t *testing.T) {
	d := newDB(t)
	g := group()
	s1, _ := d.store(t, g)
	s2, _ := d.store(t, g)
	keepAlive(t, s1, "a/1", short)
	keepAlive(t, s2, "b/1", T)
	acquire(t, s1, "a/1", "x", 0)
	time.Sleep(short.LeaseDuration + 50*time.Millisecond)

	before, _ := d.sessionRow(t, g, "a/1")
	fresh, _ := d.store(t, g)
	_, err := fresh.Acquire(t.Context(), "a/1", "x", 1)
	wantLost(t, "Acquire(a/1) on a fresh Store", err, `postgres: session "a/1" lost: session expired: tenure: session lost`)
	wantLost(t, "KeepAlive(a/1) late", s1.KeepAlive(t.Context(), "a/1", short), `postgres: session "a/1" lost: session expired: tenure: session lost`)
	_, err = s1.Acquire(t.Context(), "a/1", "x", 0)
	wantLost(t, "Acquire(a/1) after the late renewal", err, `postgres: session "a/1" ended: tenure: session lost`)
	if after, _ := d.sessionRow(t, g, "a/1"); after != before {
		t.Fatalf("row of a/1 changed from %+v to %+v", before, after)
	}
	if h, _ := d.record(t, g, "x", 1); h.Holder != "" {
		t.Fatalf("record x/1 = %+v, want none", h)
	}

	acquire(t, s2, "b/1", "x", 0)
	keepAlive(t, s1, "a/2", short)
	wantHeld(t, s1, "a/2", "b/1", short.RetryPeriod)
}

// TestATPGS08Terms checks PGS-310: a first term is the call's wall clock in milliseconds; every
// grant, also to the holder itself, takes a larger term; a record whose term is ahead of the
// clock goes on by one; and a term above math.MaxInt64 fails with no write. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS08Terms(t *testing.T) {
	d := newDB(t)
	g := group()
	s, _ := d.store(t, g)
	keepAlive(t, s, "a/1", T)

	t0 := time.Now().UnixMilli()
	first := acquire(t, s, "a/1", "x", 0)
	t1 := time.Now().UnixMilli()
	if first < core.Term(t0) || first > core.Term(t1) {
		t.Fatalf("first term %d, want within [%d, %d]", first, t0, t1)
	}
	again := acquire(t, s, "a/1", "x", 0)
	if again <= first {
		t.Fatalf("term of a reacquire %d, want above %d", again, first)
	}

	// A term far ahead of the clock goes on by one.
	ahead := int64(1) << 60
	d.exec(t, "UPDATE tenure_shards SET term = $1 WHERE grp = $2", ahead, g)
	if got := acquire(t, s, "a/1", "x", 0); got != core.Term(ahead+1) {
		t.Fatalf("term after %d = %d, want %d", ahead, got, ahead+1)
	}

	// The largest term a bigint holds, then overflow.
	d.exec(t, "UPDATE tenure_shards SET term = $1 WHERE grp = $2", int64(math.MaxInt64-1), g)
	if got := acquire(t, s, "a/1", "x", 0); got != math.MaxInt64 {
		t.Fatalf("term = %d, want %d", got, int64(math.MaxInt64))
	}
	before, _ := d.record(t, g, "x", 0)
	_, err := s.Acquire(t.Context(), "a/1", "x", 0)
	if errText(err) != "postgres: acquire x/0: term overflow" {
		t.Fatalf("Acquire at term %d = %s, want postgres: acquire x/0: term overflow", int64(math.MaxInt64), errText(err))
	}
	if after, _ := d.record(t, g, "x", 0); after != before {
		t.Fatalf("record after an overflow %+v, want %+v", after, before)
	}
	keepAlive(t, s, "a/1", T) // the session is not lost
}

// TestATPGS09HeldAndSessionless checks PGS-320: a live holder makes Acquire return
// *tenure.HeldError with the acquirer's RetryPeriod; an acquirer without a session gets
// ErrSessionLost; a record whose holder has no session row is free; and of acquirers racing for
// one shard exactly one wins, in each of 50 rounds. The acceptance test's steps were written from
// the issue's text: the original text is unavailable.
func TestATPGS09HeldAndSessionless(t *testing.T) {
	d := newDB(t)
	g := group()
	s, _ := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	acquire(t, s, "a/1", "x", 0)
	keepAlive(t, s, "c/1", T)
	wantHeld(t, s, "c/1", "a/1", 500*time.Millisecond)
	half := T
	half.RetryPeriod /= 2
	keepAlive(t, s, "c/1", half)
	wantHeld(t, s, "c/1", "a/1", 250*time.Millisecond)

	// Without a session row.
	_, err := s.Acquire(t.Context(), "z/1", "x", 0)
	wantLost(t, "Acquire(z/1)", err, `postgres: session "z/1" lost: session row not found: tenure: session lost`)

	// A record whose holder's row is gone, as after GC, is free.
	d.exec(t, "DELETE FROM tenure_sessions WHERE grp = $1 AND holder = $2", g, "a/1")
	acquire(t, s, "c/1", "x", 0)

	// Races: in each round four holders on two Stores race for a fresh shard.
	peer, _ := d.store(t, g)
	holders := []string{"r0/1", "r1/1", "r2/1", "r3/1"}
	stores := []*Store{s, peer, s, peer}
	for i, h := range holders {
		keepAlive(t, stores[i], h, T)
	}
	for round := range 50 {
		var wg sync.WaitGroup
		terms := make([]core.Term, len(holders))
		errs := make([]error, len(holders))
		start := make(chan struct{})
		for i, h := range holders {
			wg.Go(func() {
				<-start
				terms[i], errs[i] = stores[i].Acquire(t.Context(), h, "race", round)
			})
		}
		close(start)
		wg.Wait()
		rec, _ := d.record(t, g, "race", round)
		winners := 0
		for i, h := range holders {
			var held *tenure.HeldError
			switch {
			case errs[i] == nil:
				winners++
				if rec.Holder != h || rec.Term != terms[i] {
					t.Fatalf("round %d: %s won term %d, record %+v", round, h, terms[i], rec)
				}
			case errors.As(errs[i], &held) && held.Holder == rec.Holder:
			default:
				t.Fatalf("round %d: Acquire(%s) = %v, want a grant or held by %s", round, h, errs[i], rec.Holder)
			}
		}
		if winners != 1 {
			t.Fatalf("round %d: %d winners, want 1", round, winners)
		}
	}
}

// TestATPGS10Release checks PGS-330: Release clears the holder of a record that names the holder
// at the term, keeping the term and writing a new version; it leaves any other record, or none,
// as it is and returns nil, without looking at sessions. The acceptance test's steps were written
// from the issue's text: the original text is unavailable.
func TestATPGS10Release(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	t1 := acquire(t, s, "a/1", "x", 0)
	r1, _ := d.record(t, g, "x", 0)

	release := func(holder string, term core.Term) {
		t.Helper()
		if err := s.Release(t.Context(), holder, "x", 0, term); err != nil {
			t.Fatalf("Release(%q, %d) = %v", holder, term, err)
		}
	}
	release("a/1", t1+1)
	release("b/1", t1)
	release("a/2", t1)
	if r, _ := d.record(t, g, "x", 0); r != r1 {
		t.Fatalf("record after non-matching releases %+v, want %+v", r, r1)
	}
	if err := s.Release(t.Context(), "a/1", "x", 7, t1); err != nil {
		t.Fatalf("Release of an absent record = %v", err)
	}
	if _, ok := d.record(t, g, "x", 7); ok {
		t.Fatal("Release wrote an absent record")
	}
	rec.reset()
	release("a/1", math.MaxInt64+1)
	if rec.count() != 0 {
		t.Fatalf("Release of a term above math.MaxInt64 ran %d statements, want 0", rec.count())
	}

	// Release does not look at sessions: an ended holder releases.
	if err := s.CloseSession(t.Context(), "z/1"); err != nil {
		t.Fatal(err)
	}
	keepAlive(t, s, "a/2", T) // ends a/1
	release("a/1", t1)
	r2, _ := d.record(t, g, "x", 0)
	if r2.Holder != "" || r2.Term != t1 || r2.Version <= r1.Version {
		t.Fatalf("record after Release %+v, want no holder, term %d, a version above %d", r2, t1, r1.Version)
	}
	release("a/1", t1)
	if r3, _ := d.record(t, g, "x", 0); r3 != r2 {
		t.Fatalf("record after a second Release %+v, want %+v", r3, r2)
	}
}

// TestATPGS11Holdings checks PGS-340: Holdings lists every record of the space in the group,
// also those with no holder, sorted by shard, with the holder as stored whether or not its
// session is live, and nil for a space with no records. The acceptance test's steps were written
// from the issue's text: the original text is unavailable.
func TestATPGS11Holdings(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	other, _ := d.store(t, group())
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", short)
	keepAlive(t, other, "a/1", T)
	ta10 := acquire(t, s, "a/1", "x", 10)
	tb2 := acquire(t, s, "b/1", "x", 2)
	ta0 := acquire(t, s, "a/1", "x", 0)
	acquire(t, s, "a/1", "y", 1)
	acquire(t, other, "a/1", "x", 3)
	if err := s.Release(t.Context(), "a/1", "x", 0, ta0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(short.LeaseDuration + 50*time.Millisecond) // b/1 expires

	rec.reset()
	got, err := s.Holdings(t.Context(), "x")
	if err != nil {
		t.Fatal(err)
	}
	if rec.count() != 1 {
		t.Fatalf("Holdings ran %d statements, want 1", rec.count())
	}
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
		t.Fatalf("versions %d, %d, %d do not follow the writes' order", got[0].Version, got[1].Version, got[2].Version)
	}
	none, err := s.Holdings(t.Context(), "z")
	if err != nil || none != nil {
		t.Fatalf("Holdings(z) = %v, %v, want nil, nil", none, err)
	}
}

// TestATPGS26ConfirmVersions checks PGS-350 and PGS-360: every write to a shard record takes a
// version above every earlier one, of any record; Confirm reads the record with one statement
// and writes nothing; an absent record reads as Holding{Space, Shard}; and Confirm needs the
// caller's live session. The acceptance test's steps were written from the issue's text: the
// original text is unavailable.
func TestATPGS26ConfirmVersions(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	var last uint64
	step := func(what string, space string, shard int) tenure.Holding {
		t.Helper()
		h, _ := d.record(t, g, space, shard)
		if h.Version <= last {
			t.Fatalf("%s: version %d, want above %d", what, h.Version, last)
		}
		last = h.Version
		return h
	}
	t1 := acquire(t, s, "a/1", "x", 0)
	step("grant", "x", 0)
	acquire(t, s, "b/1", "y", 0)
	step("grant of another record", "y", 0)
	t2 := acquire(t, s, "a/1", "x", 0)
	step("reacquire", "x", 0)
	if err := s.Release(t.Context(), "a/1", "x", 0, t2); err != nil {
		t.Fatal(err)
	}
	released := step("release", "x", 0)
	t3 := acquire(t, s, "b/1", "x", 0)
	held := step("grant after release", "x", 0)

	rec.reset()
	got, err := s.Confirm(t.Context(), "a/1", "x", 0, t1)
	if err != nil {
		t.Fatal(err)
	}
	if got != held || got.Holder != "b/1" || got.Term != t3 {
		t.Fatalf("Confirm = %+v, want %+v", got, held)
	}
	if got.Version <= released.Version {
		t.Fatalf("Confirm's version %d, want above %d", got.Version, released.Version)
	}
	stmts := rec.statements()
	if len(stmts) != 1 || !strings.HasPrefix(stmts[0].query, "SELECT") || strings.Contains(stmts[0].query, "FOR ") {
		t.Fatalf("Confirm ran %v, want one plain SELECT", stmts)
	}
	if after, _ := d.record(t, g, "x", 0); after != held {
		t.Fatalf("record after Confirm %+v, want %+v", after, held)
	}
	absent, err := s.Confirm(t.Context(), "a/1", "x", 9, 1)
	if err != nil || absent != (tenure.Holding{Space: "x", Shard: 9}) {
		t.Fatalf("Confirm of an absent record = %+v, %v, want {x 9}", absent, err)
	}

	_, err = s.Confirm(t.Context(), "n/1", "x", 0, 1)
	wantLost(t, "Confirm(n/1)", err, `postgres: session "n/1" lost: session row not found: tenure: session lost`)
	keepAlive(t, s, "b/2", T)
	_, err = s.Confirm(t.Context(), "b/1", "x", 0, t3)
	wantLost(t, "Confirm(b/1) after b/2 opened", err, `postgres: session "b/1" lost: session expired: tenure: session lost`)
	rec.reset()
	_, err = s.Confirm(t.Context(), "b/1", "x", 0, t3)
	wantLost(t, "Confirm(b/1) again", err, `postgres: session "b/1" ended: tenure: session lost`)
	if rec.count() != 0 {
		t.Fatalf("Confirm of an ended holder ran %d statements", rec.count())
	}
}

// TestATPGS27ConfirmRace checks PGS-120: a holder renews just as its session expires while another
// holder tries to take its shard, and the takeover's grant is held back after it has locked the
// session rows, so a renewal that comes then waits for it. Whenever the renewal succeeds,
// Confirm after it shows the holder the takeover left: the taker when it was granted, the
// holder when it was refused. Over 50 rounds both outcomes are possible; they always agree. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS27ConfirmRace(t *testing.T) {
	d := newDB(t)
	g := group()
	overlooked(t, d, g)
	const lanes, rounds = 10, 5
	var mu sync.Mutex
	outcomes := map[string]int{}
	var wg sync.WaitGroup
	for lane := range lanes {
		wg.Go(func() {
			s1, _ := d.store(t, g)
			s2, rec2 := d.store(t, g)
			taker := fmt.Sprintf("t%d/1", lane)
			rec2.onStatement(func(q string) {
				if strings.HasPrefix(q, "UPDATE tenure_shards SET holder = $4") || strings.HasPrefix(q, "INSERT INTO tenure_shards") {
					time.Sleep(jitter(30 * time.Millisecond))
				}
			})
			for round := range rounds {
				holder := fmt.Sprintf("h%d/%d", lane, round)
				shard := lane*rounds + round
				// The sessions are set up with T, whose lease outlasts any wait for the database,
				// and only then does the holder's lease become tiny: Acquire decides on now(),
				// the start of its transaction, so a holder opened with tiny would have to start
				// Acquire within 200 ms, which a loaded runner can miss. The taker renews each
				// round, as the lane's rounds together can outlast T.
				keepAlive(t, s2, taker, T)
				keepAlive(t, s1, holder, T)
				acquire(t, s1, holder, "x", shard)
				keepAlive(t, s1, holder, tiny)
				// Race at the expiry, give or take 30 ms.
				time.Sleep(tiny.LeaseDuration - 30*time.Millisecond + jitter(60*time.Millisecond))
				var renewErr, takeErr error
				var takeTerm core.Term
				var race sync.WaitGroup
				// The renewal races the tiny lease's expiry; the lease it grants is T, so that
				// Confirm after it does not have to start within 200 ms either.
				race.Go(func() { renewErr = s1.KeepAlive(context.Background(), holder, T) })
				race.Go(func() { takeTerm, takeErr = s2.Acquire(context.Background(), taker, "x", shard) })
				race.Wait()
				var held *tenure.HeldError
				if takeErr != nil && !errors.As(takeErr, &held) {
					t.Errorf("Acquire(%s) = %v", taker, takeErr)
					return
				}
				outcome := "renewal lost"
				if renewErr == nil {
					got, err := s1.Confirm(context.Background(), holder, "x", shard, 1)
					switch {
					case err != nil:
						t.Errorf("Confirm(%s) after a successful renewal = %v", holder, err)
						return
					case takeErr == nil && (got.Holder != taker || got.Term != takeTerm):
						t.Errorf("Confirm(%s) = %+v after %s took the shard at term %d", holder, got, taker, takeTerm)
						return
					case takeErr != nil && got.Holder != holder:
						t.Errorf("Confirm(%s) = %+v after the takeover was refused", holder, got)
						return
					}
					outcome = "renewed, takeover refused"
					if takeErr == nil {
						outcome = "renewed, taken over"
					}
				} else if !errors.Is(renewErr, tenure.ErrSessionLost) {
					t.Errorf("KeepAlive(%s) = %v", holder, renewErr)
					return
				}
				mu.Lock()
				outcomes[outcome]++
				mu.Unlock()
				if err := s1.CloseSession(context.Background(), holder); err != nil {
					t.Errorf("CloseSession(%s) = %v", holder, err)
					return
				}
			}
		})
	}
	wg.Wait()
	t.Logf("outcomes: %v", outcomes)
}

// overlooked arranges PGS-120's case on purpose: a renewal that starts before the session's
// expiry waits for a transaction that share-locks the session row; a takeover that starts after
// the expiry share-locks the row too, as share locks do not conflict, and decides on it as it
// was; then the blocker commits and the renewal goes through, its now() being before the
// expiry. Both succeed, and Confirm after the renewal shows the takeover.
func overlooked(t *testing.T, d *testDB, g string) {
	t.Helper()
	s1, _ := d.store(t, g)
	s2, rec2 := d.store(t, g)
	// o/1's first lease leaves its renewal a second to start before the expiry.
	first := core.Timing{LeaseDuration: time.Second, RenewDeadline: 800 * time.Millisecond, RetryPeriod: 200 * time.Millisecond, SlotGrace: time.Second}
	keepAlive(t, s1, "o/1", first)
	keepAlive(t, s2, "p/1", T)
	acquire(t, s1, "o/1", "overlooked", 0)
	r, _ := d.sessionRow(t, g, "o/1")

	blocker, err := d.raw.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback() }()
	if _, err := blocker.ExecContext(t.Context(), "SELECT 1 FROM tenure_sessions WHERE grp = $1 AND holder = $2 FOR SHARE", g, "o/1"); err != nil {
		t.Fatal(err)
	}
	// The renewal confirms as soon as it returns, while the takeover's grant is held back: the
	// renewal returns only after the takeover has committed, as the takeover's share lock on the
	// session row keeps it waiting.
	renewed := make(chan error, 1)
	var got tenure.Holding
	var confirmErr error
	go func() {
		err := s1.KeepAlive(context.Background(), "o/1", T) // a lease that outlasts the test
		if err == nil {
			got, confirmErr = s1.Confirm(context.Background(), "o/1", "overlooked", 0, 1)
		}
		renewed <- err
	}()
	rec2.onStatement(func(q string) {
		if strings.HasPrefix(q, "UPDATE tenure_shards SET holder = $4") {
			time.Sleep(300 * time.Millisecond)
		}
	})
	// The renewal's now() is before the expiry; wait past the expiry before the takeover.
	time.Sleep(time.Until(time.UnixMilli(r.expiresAt)) + 50*time.Millisecond)
	taken := make(chan error, 1)
	var takeTerm core.Term
	go func() {
		var err error
		takeTerm, err = s2.Acquire(context.Background(), "p/1", "overlooked", 0)
		taken <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if err := blocker.Commit(); err != nil {
		t.Fatal(err)
	}
	takeErr, renewErr := <-taken, <-renewed
	// Both go through: the takeover decided on the row before the renewal, which started before
	// the expiry, wrote it.
	if renewErr != nil || takeErr != nil {
		t.Fatalf("overlooked renewal: KeepAlive = %v, Acquire = %d, %v; want both to succeed", renewErr, takeTerm, takeErr)
	}
	if confirmErr != nil || got.Holder != "p/1" || got.Term != takeTerm {
		t.Fatalf("Confirm after the overlooked renewal = %+v, %v, want the takeover by p/1 at term %d", got, confirmErr, takeTerm)
	}
}
