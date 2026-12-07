// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// T is the timing of PGS §10, the k8s adapter's test timing.
var T = core.Timing{
	LeaseDuration: 3 * time.Second,
	RenewDeadline: 2 * time.Second,
	RetryPeriod:   500 * time.Millisecond,
	SlotGrace:     3 * time.Second,
}

// short is a valid Timing whose sessions expire quickly, for tests that wait for an expiry.
var short = core.Timing{
	LeaseDuration: 300 * time.Millisecond,
	RenewDeadline: 200 * time.Millisecond,
	RetryPeriod:   50 * time.Millisecond,
	SlotGrace:     300 * time.Millisecond,
}

// store returns a Store of group g on a new recorded *sql.DB of d, and its recorder.
func (d *testDB) store(t testing.TB, g string, opts ...Option) (*Store, *recorder) {
	t.Helper()
	db, rec := d.open(t)
	s := NewStore(db, g, opts...)
	if s.err != nil {
		t.Fatalf("NewStore: %v", s.err)
	}
	return s, rec
}

// sessionRow is a tenure_sessions row as a test reads it.
type sessionRow struct {
	member string
	// leaseMS is lease_ms; spanMS is expires_at − renewed_at in milliseconds.
	leaseMS, spanMS int64
	// live reports expires_at > now().
	live bool
	// renewedAt and expiresAt are the epoch milliseconds of the row's times.
	renewedAt, expiresAt int64
}

// sessionRow reads the session row of holder in group g; ok is false when there is none.
func (d *testDB) sessionRow(t testing.TB, g, holder string) (r sessionRow, ok bool) {
	t.Helper()
	rows, err := d.raw.QueryContext(context.Background(), `SELECT member, lease_ms,
		(extract(epoch FROM expires_at - renewed_at) * 1000)::bigint, expires_at > now(),
		(extract(epoch FROM renewed_at) * 1000)::bigint, (extract(epoch FROM expires_at) * 1000)::bigint
		FROM tenure_sessions WHERE grp = $1 AND holder = $2`, g, holder)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return sessionRow{}, false
	}
	if err := rows.Scan(&r.member, &r.leaseMS, &r.spanMS, &r.live, &r.renewedAt, &r.expiresAt); err != nil {
		t.Fatal(err)
	}
	return r, true
}

// countRows returns the number of rows of table in group g.
func (d *testDB) countRows(t testing.TB, table, g string) int {
	t.Helper()
	var n int
	if err := d.raw.QueryRowContext(context.Background(), "SELECT count(*) FROM "+table+" WHERE grp = $1", g).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// keepAlive calls KeepAlive and fails the test on an error.
func keepAlive(t testing.TB, s *Store, holder string, timing core.Timing) {
	t.Helper()
	if err := s.KeepAlive(t.Context(), holder, timing); err != nil {
		t.Fatalf("KeepAlive(%q) = %v, want nil", holder, err)
	}
}

// wantLost checks that err matches tenure.ErrSessionLost with the text want.
func wantLost(t testing.TB, call string, err error, want string) {
	t.Helper()
	if !errors.Is(err, tenure.ErrSessionLost) || err.Error() != want {
		t.Fatalf("%s = %s, want %s (matching tenure.ErrSessionLost)", call, errText(err), want)
	}
}

// statementsLike returns the recorded statements whose SQL contains part.
func statementsLike(rec *recorder, part string) []statement {
	var out []statement
	for _, s := range rec.statements() {
		if strings.Contains(s.query, part) {
			out = append(out, s)
		}
	}
	return out
}

// TestATPGS04Sessions checks PGS-200 to PGS-220: KeepAlive keeps one row per holder whose expiry
// is the lease duration after its renewal, on the database's clock; a renewal moves both on;
// invalid timing is rejected with no statement; a renewal whose row is gone, or has expired,
// fails with an error matching tenure.ErrSessionLost, and later calls fail at once with no
// statement. The acceptance test's steps were written from the issue's text: the original text
// is unavailable.
func TestATPGS04Sessions(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)

	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	r1, ok := d.sessionRow(t, g, "a/1")
	if !ok || !r1.live || r1.member != "a" || r1.leaseMS != 3000 || r1.spanMS != 3000 {
		t.Fatalf("row of a/1 = %+v, %v; want a live row of member a with lease_ms 3000 and expires_at − renewed_at 3000 ms", r1, ok)
	}
	if n := d.countRows(t, "tenure_sessions", g); n != 2 {
		t.Fatalf("%d session rows, want 2", n)
	}

	time.Sleep(20 * time.Millisecond)
	long := T
	long.LeaseDuration, long.SlotGrace = 4*time.Second+time.Microsecond, 5*time.Second
	keepAlive(t, s, "a/1", long)
	r2, _ := d.sessionRow(t, g, "a/1")
	if r2.renewedAt <= r1.renewedAt || r2.leaseMS != 4001 || r2.spanMS != 4001 {
		t.Fatalf("row of a/1 after renewal = %+v, want renewed_at after %d and lease 4001 ms (rounded up)", r2, r1.renewedAt)
	}
	if n := d.countRows(t, "tenure_sessions", g); n != 2 {
		t.Fatalf("%d session rows after a renewal, want 2", n)
	}

	rec.reset()
	bad := T
	bad.SlotGrace = time.Second
	err := s.KeepAlive(t.Context(), "a/1", bad)
	want := "postgres: KeepAlive: core: invalid timing: SlotGrace 1s must be at least LeaseDuration 3s"
	if !errors.Is(err, core.ErrInvalidTiming) || err.Error() != want {
		t.Fatalf("KeepAlive with an invalid timing = %s, want %s", errText(err), want)
	}
	if n := rec.count(); n != 0 {
		t.Fatalf("KeepAlive with an invalid timing ran %d statements, want 0", n)
	}

	// The row disappears behind the Store's back.
	d.exec(t, "DELETE FROM tenure_sessions WHERE grp = $1 AND holder = $2", g, "a/1")
	wantLost(t, "KeepAlive(a/1) without its row", s.KeepAlive(t.Context(), "a/1", T),
		`postgres: session "a/1" lost: session row not found: tenure: session lost`)
	rec.reset()
	wantLost(t, "KeepAlive(a/1) again", s.KeepAlive(t.Context(), "a/1", T), `postgres: session "a/1" ended: tenure: session lost`)
	if n := rec.count(); n != 0 {
		t.Fatalf("KeepAlive of an ended holder ran %d statements, want 0", n)
	}
	if _, ok := d.sessionRow(t, g, "a/1"); ok {
		t.Fatal("KeepAlive of an ended holder wrote a row")
	}

	// A renewal after expiry fails and changes nothing.
	keepAlive(t, s, "c/1", short)
	time.Sleep(short.LeaseDuration + 100*time.Millisecond)
	before, _ := d.sessionRow(t, g, "c/1")
	wantLost(t, "KeepAlive(c/1) after expiry", s.KeepAlive(t.Context(), "c/1", short),
		`postgres: session "c/1" lost: session expired: tenure: session lost`)
	if after, _ := d.sessionRow(t, g, "c/1"); after != before {
		t.Fatalf("a late renewal changed the row from %+v to %+v", before, after)
	}

	// Another Store, which has never seen c/1, cannot open its expired row again.
	other, _ := d.store(t, g)
	wantLost(t, "KeepAlive(c/1) on another Store", other.KeepAlive(t.Context(), "c/1", T),
		`postgres: session "c/1" lost: session expired: tenure: session lost`)

	// b/1 was left alone.
	if r, _ := d.sessionRow(t, g, "b/1"); !r.live {
		t.Fatalf("row of b/1 = %+v, want live", r)
	}
	if args := statementsLike(rec, "tenure_sessions"); len(args) == 0 {
		t.Fatal("no session statement recorded")
	}
}

// TestSessionArguments checks the context and argument checks of KeepAlive and CloseSession: a
// done context returns its own error, the configuration error comes next, then the holder and
// the timing, all with no statement.
func TestSessionArguments(t *testing.T) {
	db, rec := offlineDB(t)
	s := NewStore(db, "g")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	bad := T
	bad.RetryPeriod = 0
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"KeepAlive canceled", s.KeepAlive(canceled, "", bad), "context canceled"},
		{"KeepAlive config", NewStore(nil, "g").KeepAlive(t.Context(), "", bad), "postgres: nil database"},
		{"KeepAlive holder", s.KeepAlive(t.Context(), "", bad), `postgres: KeepAlive: invalid holder "": is empty`},
		{"KeepAlive holder member", s.KeepAlive(t.Context(), "/1", T), `postgres: KeepAlive: invalid holder "/1": member ID "" is empty`},
		{"KeepAlive timing", s.KeepAlive(t.Context(), "a/1", bad), "postgres: KeepAlive: core: invalid timing: RetryPeriod 0s must be in (0s, 24h0m0s]"},
		{"CloseSession canceled", s.CloseSession(canceled, ""), "context canceled"},
		{"CloseSession config", NewStore(db, "").CloseSession(t.Context(), ""), `postgres: invalid group "": is empty`},
		{"CloseSession holder", s.CloseSession(t.Context(), "a\x00"), `postgres: CloseSession: invalid holder "a\x00": contains a zero byte`},
	}
	for _, tt := range tests {
		if got := errText(tt.err); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, got, tt.want)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d statements ran, want 0", n)
	}
	if !errors.Is(s.KeepAlive(canceled, "a/1", T), context.Canceled) {
		t.Error("KeepAlive with a canceled context does not match context.Canceled")
	}
}

// TestKeepAliveHolderRule checks PGS-210's holder rule: opening a session ends every other live
// session of the same member ID in the same transaction, whatever their Store, and of no other
// member; a holder without "/" is a member ID of its own.
func TestKeepAliveHolderRule(t *testing.T) {
	d := newDB(t)
	g := group()
	s1, _ := d.store(t, g)
	s2, _ := d.store(t, g)

	keepAlive(t, s1, "a/1", T)
	keepAlive(t, s1, "ab/1", T)
	keepAlive(t, s2, "a/2", T)
	if r, _ := d.sessionRow(t, g, "a/1"); r.live {
		t.Fatal("a/1 is live after a/2 opened")
	}
	if r, _ := d.sessionRow(t, g, "ab/1"); !r.live {
		t.Fatal("ab/1 ended when a/2 opened")
	}
	wantLost(t, "KeepAlive(a/1)", s1.KeepAlive(t.Context(), "a/1", T), `postgres: session "a/1" lost: session expired: tenure: session lost`)

	// a/2 renews, and stays the one live incarnation.
	keepAlive(t, s2, "a/2", T)
	if r, _ := d.sessionRow(t, g, "a/2"); !r.live || r.member != "a" {
		t.Fatalf("row of a/2 = %+v, want live, member a", r)
	}

	// The holder "a" is member a: it ends a/2.
	keepAlive(t, s1, "a", T)
	if r, _ := d.sessionRow(t, g, "a/2"); r.live {
		t.Fatal("a/2 is live after holder a opened")
	}
	if r, _ := d.sessionRow(t, g, "a"); !r.live || r.member != "a" {
		t.Fatalf("row of a = %+v, want live, member a", r)
	}

	// Another group is left alone.
	other, _ := d.store(t, group())
	keepAlive(t, other, "ab/2", T)
	if r, _ := d.sessionRow(t, g, "ab/1"); !r.live {
		t.Fatal("ab/1 ended when ab/2 opened in another group")
	}
}

// TestCloseSessionEndsHolder checks PGS-230: CloseSession clears the holder from its shard and
// slot rows, keeping terms and moving versions on, ends its session row for good, also in other
// Stores, and keeps a holder that never had a session from ever opening one.
func TestCloseSessionEndsHolder(t *testing.T) {
	d := newDB(t)
	g := group()
	s, rec := d.store(t, g)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	d.exec(t, `INSERT INTO tenure_shards (grp, space, shard, holder, term, version) VALUES
		($1, 'x', 0, 'a/1', 10, nextval('tenure_shard_versions')),
		($1, 'x', 1, 'b/1', 11, nextval('tenure_shard_versions')),
		($1, 'y', 0, 'a/1', 12, nextval('tenure_shard_versions'))`, g)
	d.exec(t, `INSERT INTO tenure_slots (grp, slot, holder) VALUES ($1, 0, 'b/1'), ($1, 1, 'a/1')`, g)
	versions := func() map[string]int64 {
		rows, err := d.raw.QueryContext(t.Context(), "SELECT space || '/' || shard || ' ' || holder || ' ' || term, version FROM tenure_shards WHERE grp = $1", g)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		out := map[string]int64{}
		for rows.Next() {
			var k string
			var v int64
			if err := rows.Scan(&k, &v); err != nil {
				t.Fatal(err)
			}
			out[k] = v
		}
		return out
	}
	before := versions()

	if err := s.CloseSession(t.Context(), "a/1"); err != nil {
		t.Fatalf("CloseSession(a/1) = %v", err)
	}
	after := versions()
	if _, ok := after["x/0  10"]; !ok || after["x/0  10"] <= before["x/0 a/1 10"] {
		t.Errorf("records after CloseSession = %v (before %v), want x/0 cleared at term 10 with a new version", after, before)
	}
	if _, ok := after["y/0  12"]; !ok || after["y/0  12"] <= before["y/0 a/1 12"] {
		t.Errorf("records after CloseSession = %v (before %v), want y/0 cleared at term 12 with a new version", after, before)
	}
	if after["x/1 b/1 11"] != before["x/1 b/1 11"] {
		t.Errorf("records after CloseSession = %v (before %v), want x/1 unchanged", after, before)
	}
	var slots string
	if err := d.raw.QueryRowContext(t.Context(), "SELECT string_agg(slot || '=' || holder, ',' ORDER BY slot) FROM tenure_slots WHERE grp = $1", g).Scan(&slots); err != nil {
		t.Fatal(err)
	}
	if slots != "0=b/1,1=" {
		t.Errorf("slots after CloseSession = %s, want 0=b/1,1=", slots)
	}
	if r, ok := d.sessionRow(t, g, "a/1"); !ok || r.live || r.leaseMS != 3000 {
		t.Errorf("row of a/1 after CloseSession = %+v, %v, want ended, lease_ms 3000 kept", r, ok)
	}
	rec.reset()
	wantLost(t, "KeepAlive(a/1) after CloseSession", s.KeepAlive(t.Context(), "a/1", T), `postgres: session "a/1" ended: tenure: session lost`)
	if rec.count() != 0 {
		t.Errorf("KeepAlive after CloseSession ran %d statements, want 0", rec.count())
	}
	other, _ := d.store(t, g)
	wantLost(t, "KeepAlive(a/1) on another Store", other.KeepAlive(t.Context(), "a/1", T),
		`postgres: session "a/1" lost: session expired: tenure: session lost`)
	if r, _ := d.sessionRow(t, g, "b/1"); !r.live {
		t.Error("b/1 ended")
	}

	// Closing again, and closing a holder never seen, succeed; the latter can never open.
	if err := s.CloseSession(t.Context(), "a/1"); err != nil {
		t.Fatalf("CloseSession(a/1) again = %v", err)
	}
	if err := other.CloseSession(t.Context(), "c/1"); err != nil {
		t.Fatalf("CloseSession(c/1) = %v", err)
	}
	if r, ok := d.sessionRow(t, g, "c/1"); !ok || r.live || r.member != "c" {
		t.Fatalf("row of c/1 = %+v, %v, want an ended row of member c", r, ok)
	}
	fresh, _ := d.store(t, g)
	wantLost(t, "KeepAlive(c/1) after CloseSession", fresh.KeepAlive(t.Context(), "c/1", T),
		`postgres: session "c/1" lost: session expired: tenure: session lost`)
	// A new incarnation of c opens fine.
	keepAlive(t, fresh, "c/2", T)
}

// TestATPGS13GC checks PGS-240 for session rows, and for member rows in its members/ subtests
// (see gcMemberRows): after a successful KeepAlive, at most once per
// GC interval of the Store's clock, the Store deletes the group's rows that expired more than the
// interval and more than their own lease duration ago; GC off deletes nothing. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS13GC(t *testing.T) {
	d := newDB(t)
	// seed writes rows of g that expired agoMS ago with lease leaseMS: name=lease/ago.
	seed := func(t *testing.T, g string) {
		for _, r := range []struct {
			holder         string
			leaseMS, agoMS int64
		}{
			{"old/1", 1000, 6000},    // past 5 s and 1 s and its lease
			{"mid/1", 1000, 3000},    // past 1 s and its lease, not 5 s
			{"long/1", 10000, 6000},  // past both intervals, not its lease
			{"recent/1", 3000, 2000}, // past 1 s, not its lease
		} {
			d.exec(t, `INSERT INTO tenure_sessions (grp, holder, member, lease_ms, renewed_at, expires_at)
				VALUES ($1, $2, $3, $4, now() - ($4::bigint + $5::bigint) * interval '1 millisecond', now() - $5::bigint * interval '1 millisecond')`,
				g, r.holder, memberOf(r.holder), r.leaseMS, r.agoMS)
		}
	}
	left := func(t *testing.T, g string) string {
		var s string
		if err := d.raw.QueryRowContext(t.Context(), "SELECT coalesce(string_agg(holder, ',' ORDER BY holder), '') FROM tenure_sessions WHERE grp = $1", g).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	tests := []struct {
		name string
		gc   time.Duration
		want string
	}{
		{"5s", 5 * time.Second, "live/1,long/1,mid/1,recent/1"},
		{"1s", time.Second, "live/1,long/1,recent/1"},
		{"off", 0, "live/1,long/1,mid/1,old/1,recent/1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := group()
			seed(t, g)
			other := group()
			seed(t, other)
			s, rec := d.store(t, g, WithGC(tt.gc))
			clock := time.Now()
			s.now = func() time.Time { return clock }
			keepAlive(t, s, "live/1", T)
			if got := left(t, g); got != tt.want {
				t.Fatalf("rows after the first KeepAlive: %s, want %s", got, tt.want)
			}
			if got := left(t, other); got != "long/1,mid/1,old/1,recent/1" {
				t.Fatalf("rows of another group: %s, want all four", got)
			}
			deletes := len(statementsLike(rec, "DELETE FROM tenure_sessions"))
			if tt.gc == 0 {
				if deletes != 0 {
					t.Fatalf("GC off ran %d DELETE statements", deletes)
				}
				return
			}
			if deletes != 1 {
				t.Fatalf("%d DELETE statements after the first KeepAlive, want 1", deletes)
			}
			// Within the interval, no GC; once it has passed, GC runs again.
			clock = clock.Add(tt.gc - time.Nanosecond)
			keepAlive(t, s, "live/1", T)
			if n := len(statementsLike(rec, "DELETE FROM tenure_sessions")); n != 1 {
				t.Fatalf("%d DELETE statements within the interval, want 1", n)
			}
			clock = clock.Add(time.Nanosecond)
			keepAlive(t, s, "live/1", T)
			if n := len(statementsLike(rec, "DELETE FROM tenure_sessions")); n != 2 {
				t.Fatalf("%d DELETE statements after the interval, want 2", n)
			}
			// A failed KeepAlive runs no GC.
			clock = clock.Add(tt.gc)
			_ = s.KeepAlive(t.Context(), "gone/1", core.Timing{})
			if n := len(statementsLike(rec, "DELETE FROM tenure_sessions")); n != 2 {
				t.Fatalf("%d DELETE statements after a failed KeepAlive, want 2", n)
			}
		})
	}
	gcMemberRows(t, d)
}
