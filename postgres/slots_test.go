// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
)

// claim calls ClaimSlot and fails the test unless it returns want.
func claim(t testing.TB, s *Store, holder string, want int) {
	t.Helper()
	got, err := s.ClaimSlot(t.Context(), holder)
	if err != nil || got != want {
		t.Fatalf("ClaimSlot(%q) = %d, %v, want %d, nil", holder, got, err, want)
	}
}

// wantNoSlot checks that ClaimSlot of holder returns -1 and the no-slot error of count.
func wantNoSlot(t testing.TB, s *Store, holder string, count int) {
	t.Helper()
	got, err := s.ClaimSlot(t.Context(), holder)
	want := fmt.Sprintf("postgres: no free slot among %d: tenure: no free slot", count)
	if got != -1 || !errors.Is(err, tenure.ErrNoSlot) || err.Error() != want {
		t.Fatalf("ClaimSlot(%q) = %d, %s, want -1, %s", holder, got, errText(err), want)
	}
}

// setSlots calls SetSlots and fails the test on an error.
func setSlots(t testing.TB, s *Store, n int) {
	t.Helper()
	if err := s.SetSlots(t.Context(), n); err != nil {
		t.Fatalf("SetSlots(%d) = %v", n, err)
	}
}

// wantSlots checks that Slots returns the holders, their count being the slot count.
func wantSlots(t testing.TB, s *Store, holders ...string) {
	t.Helper()
	n, got, err := s.Slots(t.Context())
	if err != nil || n != len(holders) || !slices.Equal(got, holders) {
		t.Fatalf("Slots() = %d, %q, %v, want %d, %q, nil", n, got, err, len(holders), holders)
	}
}

// TestSlotArguments checks the context and argument checks of the slot methods, with no
// statement.
func TestSlotArguments(t *testing.T) {
	db, rec := offlineDB(t)
	s := NewStore(db, "g")
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	claimErr := func(n int, err error) string { return fmt.Sprintf("%d, %s", n, errText(err)) }
	slotsErr := func(n int, h []string, err error) string { return fmt.Sprintf("%d, %q, %s", n, h, errText(err)) }
	tests := []struct {
		name, got, want string
	}{
		{"SetSlots canceled", errText(s.SetSlots(canceled, -1)), "context canceled"},
		{"SetSlots config", errText(NewStore(nil, "g").SetSlots(ctx, -1)), "postgres: nil database"},
		{"SetSlots negative", errText(s.SetSlots(ctx, -1)), "postgres: SetSlots: invalid slot count -1: is negative"},
		{"SetSlots above", errText(s.SetSlots(ctx, 10001)), "postgres: SetSlots: invalid slot count 10001: is above 10000"},
		{"ClaimSlot canceled", claimErr(s.ClaimSlot(canceled, "")), "-1, context canceled"},
		{"ClaimSlot config", claimErr(NewStore(db, "").ClaimSlot(ctx, "")), `-1, postgres: invalid group "": is empty`},
		{"ClaimSlot holder", claimErr(s.ClaimSlot(ctx, "")), `-1, postgres: ClaimSlot: invalid holder "": is empty`},
		{"ReleaseSlot canceled", errText(s.ReleaseSlot(canceled, "", -1)), "context canceled"},
		{"ReleaseSlot holder", errText(s.ReleaseSlot(ctx, "/x", -1)), `postgres: ReleaseSlot: invalid holder "/x": member ID "" is empty`},
		{"ReleaseSlot negative", errText(s.ReleaseSlot(ctx, "a/1", -1)), "postgres: ReleaseSlot: invalid slot -1: is negative"},
		{"ReleaseSlot above", errText(s.ReleaseSlot(ctx, "a/1", 10000)), "postgres: ReleaseSlot: invalid slot 10000: is above 9999"},
		{"Slots canceled", slotsErr(s.Slots(canceled)), "0, [], context canceled"},
		{"Slots config", slotsErr(NewStore(nil, "g").Slots(ctx)), "0, [], postgres: nil database"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, tt.got, tt.want)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d statements ran, want 0", n)
	}
}

// TestATPGS12CloseSession checks PGS-230 with records and slots: CloseSession clears the holder
// from its shard and slot records, keeping terms, so other holders take them at once, and the
// closed holder can neither renew, acquire, confirm nor claim. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS12CloseSession(t *testing.T) {
	d := newDB(t)
	g := group()
	s1, _ := d.store(t, g)
	s2, rec2 := d.store(t, g)
	keepAlive(t, s1, "a/1", T)
	keepAlive(t, s2, "b/1", T)
	setSlots(t, s1, 1)
	ta := acquire(t, s1, "a/1", "x", 0)
	claim(t, s1, "a/1", 0)
	wantHeld(t, s2, "b/1", "a/1", T.RetryPeriod)
	wantNoSlot(t, s2, "b/1", 1)
	before, _ := d.record(t, g, "x", 0)

	if err := s1.CloseSession(t.Context(), "a/1"); err != nil {
		t.Fatal(err)
	}
	after, _ := d.record(t, g, "x", 0)
	if after.Holder != "" || after.Term != ta || after.Version <= before.Version {
		t.Fatalf("record after CloseSession %+v, want no holder at term %d with a version above %d", after, ta, before.Version)
	}
	wantSlots(t, s2, "")
	tb := acquire(t, s2, "b/1", "x", 0)
	if tb <= ta {
		t.Fatalf("term %d after CloseSession, want above %d", tb, ta)
	}
	claim(t, s2, "b/1", 0)

	wantLost(t, "KeepAlive(a/1)", s1.KeepAlive(t.Context(), "a/1", T), `postgres: session "a/1" ended: tenure: session lost`)
	_, err := s1.Acquire(t.Context(), "a/1", "x", 1)
	wantLost(t, "Acquire(a/1)", err, `postgres: session "a/1" ended: tenure: session lost`)
	_, err = s1.Confirm(t.Context(), "a/1", "x", 0, ta)
	wantLost(t, "Confirm(a/1)", err, `postgres: session "a/1" ended: tenure: session lost`)
	n, err := s1.ClaimSlot(t.Context(), "a/1")
	if n != -1 {
		t.Fatalf("ClaimSlot(a/1) = %d, want -1", n)
	}
	wantLost(t, "ClaimSlot(a/1)", err, `postgres: session "a/1" ended: tenure: session lost`)

	// From a Store that has never seen a/1, the database says the same.
	rec2.reset()
	n, err = s2.ClaimSlot(t.Context(), "a/1")
	if n != -1 {
		t.Fatalf("ClaimSlot(a/1) on another Store = %d, want -1", n)
	}
	wantLost(t, "ClaimSlot(a/1) on another Store", err, `postgres: session "a/1" lost: session expired: tenure: session lost`)
}

// TestATPGS14Slots checks PGS-400 and PGS-430: SetSlots sets the group's count without touching
// slot records, and Slots returns, with one statement, the count and each slot's holder while its
// session row is live, "" otherwise, and 0, nil, nil for a count of 0 or none. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS14Slots(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	if n, h, err := s.Slots(t.Context()); n != 0 || h != nil || err != nil {
		t.Fatalf("Slots() with no count = %d, %q, %v, want 0, nil, nil", n, h, err)
	}
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", short)
	keepAlive(t, s, "c/1", T)
	setSlots(t, s, 4)
	wantSlots(t, s, "", "", "", "")
	claim(t, s, "a/1", 0)
	claim(t, s, "b/1", 1)
	claim(t, s, "c/1", 2)
	rec.reset()
	wantSlots(t, s, "a/1", "b/1", "c/1", "")
	if rec.count() != 1 {
		t.Fatalf("Slots ran %d statements, want 1", rec.count())
	}

	// A session that expires, one whose row is gone, and one of another group.
	time.Sleep(short.LeaseDuration + 50*time.Millisecond)
	d.exec(t, "DELETE FROM tenure_sessions WHERE grp = $1 AND holder = $2", g, "c/1")
	other, _ := d.store(t, group())
	keepAlive(t, other, "z/1", T)
	setSlots(t, other, 4)
	claim(t, other, "z/1", 0)
	wantSlots(t, s, "a/1", "", "", "")

	// Lowering the count hides slots at or above it and keeps their records.
	setSlots(t, s, 1)
	wantSlots(t, s, "a/1")
	var held string
	if err := d.raw.QueryRowContext(t.Context(), "SELECT string_agg(slot || '=' || holder, ',' ORDER BY slot) FROM tenure_slots WHERE grp = $1", g).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held != "0=a/1,1=b/1,2=c/1" {
		t.Fatalf("slot records %s, want 0=a/1,1=b/1,2=c/1", held)
	}
	setSlots(t, s, 0)
	if n, h, err := s.Slots(t.Context()); n != 0 || h != nil || err != nil {
		t.Fatalf("Slots() with count 0 = %d, %q, %v, want 0, nil, nil", n, h, err)
	}
	setSlots(t, s, 10000)
	if n, h, err := s.Slots(t.Context()); n != 10000 || len(h) != 10000 || h[0] != "a/1" || err != nil {
		t.Fatalf("Slots() with count 10000 = %d, %d holders (first %q), %v", n, len(h), h[0], err)
	}
}

// TestATPGS15ClaimSlot checks PGS-410: ClaimSlot returns the holder's own lowest slot below the
// count without writing, claims the lowest free slot otherwise (no record, no holder, or a holder
// without a live session row), refuses a holder whose slot is retired, and claims of a group never
// race: three concurrent claims on two slots give two distinct slots and one ErrNoSlot, in each of
// 20 rounds. The acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATPGS15ClaimSlot(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", short)
	keepAlive(t, s, "c/1", T)

	wantNoSlot(t, s, "a/1", 0)
	setSlots(t, s, 3)
	claim(t, s, "a/1", 0)
	rec.reset()
	claim(t, s, "a/1", 0)
	if n := len(statementsLike(rec, "INSERT INTO tenure_slots")); n != 0 {
		t.Fatalf("a claim of the holder's own slot wrote %d times", n)
	}
	claim(t, s, "b/1", 1)
	claim(t, s, "c/1", 2)
	keepAlive(t, s, "d/1", T)
	wantNoSlot(t, s, "d/1", 3)

	// b/1 expires: its slot is free. c/1's row is gone: its slot is free too.
	time.Sleep(short.LeaseDuration + 50*time.Millisecond)
	claim(t, s, "d/1", 1)
	d.exec(t, "DELETE FROM tenure_sessions WHERE grp = $1 AND holder = $2", g, "c/1")
	keepAlive(t, s, "e/1", T)
	claim(t, s, "e/1", 2)
	n, err := s.ClaimSlot(t.Context(), "b/1")
	if n != -1 {
		t.Fatalf("ClaimSlot(b/1) = %d, want -1", n)
	}
	wantLost(t, "ClaimSlot(b/1)", err, `postgres: session "b/1" lost: session expired: tenure: session lost`)

	// A retired slot: e/1 holds slot 2, the count drops to 2, slot 0 is freed; e/1 gets none.
	setSlots(t, s, 2)
	if err := s.ReleaseSlot(t.Context(), "a/1", 0); err != nil {
		t.Fatal(err)
	}
	wantNoSlot(t, s, "e/1", 2)
	claim(t, s, "a/1", 0)

	// Races: three holders on three Stores, two slots, a fresh group each round.
	for round := range 20 {
		rg := group()
		stores := make([]*Store, 3)
		holders := []string{"r0/1", "r1/1", "r2/1"}
		for i := range stores {
			stores[i], _ = d.store(t, rg)
			keepAlive(t, stores[i], holders[i], T)
		}
		setSlots(t, stores[0], 2)
		slots := make([]int, 3)
		errs := make([]error, 3)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range stores {
			wg.Go(func() {
				<-start
				slots[i], errs[i] = stores[i].ClaimSlot(t.Context(), holders[i])
			})
		}
		close(start)
		wg.Wait()
		var got []int
		noSlot := 0
		for i := range stores {
			switch {
			case errs[i] == nil:
				got = append(got, slots[i])
			case errors.Is(errs[i], tenure.ErrNoSlot) && slots[i] == -1:
				noSlot++
			default:
				t.Fatalf("round %d: ClaimSlot(%s) = %d, %v", round, holders[i], slots[i], errs[i])
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, []int{0, 1}) || noSlot != 1 {
			t.Fatalf("round %d: slots %v and %d ErrNoSlot, want [0 1] and 1", round, got, noSlot)
		}
	}
}

// TestATPGS16ReleaseSlot checks PGS-420: ReleaseSlot clears a slot record that names the holder,
// leaves any other record, or none, as it is and returns nil, and does not look at sessions. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS16ReleaseSlot(t *testing.T) {
	d := newDB(t)
	g := group()
	s, _ := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	setSlots(t, s, 2)
	claim(t, s, "a/1", 0)
	claim(t, s, "b/1", 1)
	release := func(holder string, slot int) {
		t.Helper()
		if err := s.ReleaseSlot(t.Context(), holder, slot); err != nil {
			t.Fatalf("ReleaseSlot(%q, %d) = %v", holder, slot, err)
		}
	}
	release("b/1", 0)
	release("a/2", 0)
	release("a/1", 5)
	wantSlots(t, s, "a/1", "b/1")

	// An ended holder releases its slot: ReleaseSlot does not look at sessions.
	keepAlive(t, s, "a/2", T)
	release("a/1", 0)
	var holder string
	if err := d.raw.QueryRowContext(t.Context(), "SELECT holder FROM tenure_slots WHERE grp = $1 AND slot = 0", g).Scan(&holder); err != nil || holder != "" {
		t.Fatalf("slot 0 holder %q, %v, want \"\"", holder, err)
	}
	claim(t, s, "a/2", 0)
	release("b/1", 1)
	release("b/1", 1)
	wantSlots(t, s, "a/2", "")
}
