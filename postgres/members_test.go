// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/membershiptest"
	"github.com/hmdsefi/tenure/storetest"
)

// sameMember reports whether a and b are equal, comparing times with Equal.
func sameMember(a, b core.Member) bool {
	return a.ID == b.ID && a.Addr == b.Addr && maps.Equal(a.Meta, b.Meta) && (a.Meta == nil) == (b.Meta == nil) &&
		a.Draining == b.Draining && a.Slot == b.Slot && a.JoinAt.Equal(b.JoinAt) && a.LeaveAt.Equal(b.LeaveAt)
}

// TestMemberRecordEncoding checks the member record against the Kubernetes adapter's vectors
// (AT-K8S-04), and its decoding (PGS-500).
func TestMemberRecordEncoding(t *testing.T) {
	noon := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	plus2 := time.FixedZone("UTC+2", 2*60*60)
	vectors := []struct {
		name    string
		member  core.Member
		json    string
		decoded core.Member
	}{
		{
			name:    "minimal",
			member:  core.Member{ID: "pod-0", Slot: 3},
			json:    `{"v":1,"id":"pod-0"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1},
		},
		{
			name:    "empty meta",
			member:  core.Member{ID: "pod-0", Meta: map[string]string{}, Slot: -1},
			json:    `{"v":1,"id":"pod-0"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1},
		},
		{
			name: "every field",
			member: core.Member{
				ID: "web-7d9f-xk2p", Addr: "10.0.0.7:8080", Meta: map[string]string{"zone": "a", "app": "x<y>&"},
				Draining: true, Slot: 2, JoinAt: noon, LeaveAt: noon.Add(time.Hour + 500*time.Millisecond),
			},
			json: `{"v":1,"id":"web-7d9f-xk2p","addr":"10.0.0.7:8080","meta":{"app":"x<y>&","zone":"a"},` +
				`"draining":true,"joinAt":"2026-11-02T12:00:00Z","leaveAt":"2026-11-02T13:00:00.5Z"}`,
			decoded: core.Member{
				ID: "web-7d9f-xk2p", Addr: "10.0.0.7:8080", Meta: map[string]string{"zone": "a", "app": "x<y>&"},
				Draining: true, Slot: -1, JoinAt: noon, LeaveAt: noon.Add(time.Hour + 500*time.Millisecond),
			},
		},
		{
			name:    "leaveAt only, in another zone, with nanoseconds",
			member:  core.Member{ID: "pod-0", LeaveAt: noon.Add(time.Nanosecond).In(plus2)},
			json:    `{"v":1,"id":"pod-0","leaveAt":"2026-11-02T12:00:00.000000001Z"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1, LeaveAt: noon.Add(time.Nanosecond)},
		},
		{
			name:    "joinAt in local time",
			member:  core.Member{ID: "a.b", JoinAt: time.Unix(noon.Unix(), 0)},
			json:    `{"v":1,"id":"a.b","joinAt":"2026-11-02T12:00:00Z"}`,
			decoded: core.Member{ID: "a.b", Slot: -1, JoinAt: noon},
		},
		{
			name:    "reserved meta key",
			member:  core.Member{ID: "pod-0", Meta: map[string]string{"tenure.spaces": "orders:16"}},
			json:    `{"v":1,"id":"pod-0","meta":{"tenure.spaces":"orders:16"}}`,
			decoded: core.Member{ID: "pod-0", Slot: -1, Meta: map[string]string{"tenure.spaces": "orders:16"}},
		},
	}
	for _, v := range vectors {
		t.Run(v.name, func(t *testing.T) {
			got := encodeMember(v.member)
			if got != v.json {
				t.Errorf("encodeMember =\n  %s\nwant\n  %s", got, v.json)
			}
			m, err := decodeMember(v.member.ID, got)
			if err != nil {
				t.Fatalf("decodeMember: %v", err)
			}
			if !sameMember(m, v.decoded) {
				t.Errorf("decodeMember = %+v, want %+v", m, v.decoded)
			}
			for _, tm := range []time.Time{m.JoinAt, m.LeaveAt} {
				if !tm.IsZero() && tm.Location() != time.UTC {
					t.Errorf("decoded time %v is not in UTC", tm)
				}
			}
		})
	}

	t.Run("unknown fields and slot ignored", func(t *testing.T) {
		m, err := decodeMember("pod-0", `{"v":1,"id":"pod-0","slot":4,"weight":3,"loads":{"markets":{"n":8}},"addr":"a:1"}`)
		if err != nil {
			t.Fatal(err)
		}
		if want := (core.Member{ID: "pod-0", Addr: "a:1", Slot: -1}); !sameMember(m, want) {
			t.Errorf("decodeMember = %+v, want %+v", m, want)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct{ json, want string }{
			{`{"v":2,"id":"pod-0"}`, "postgres: member record: version 2, want 1"},
			{`{"id":"pod-0"}`, "postgres: member record: version 0, want 1"},
			{`{"v":1,"id":"pod-1"}`, `postgres: member record: id "pod-1", want "pod-0"`},
			{`{"v":1}`, `postgres: member record: id "", want "pod-0"`},
			{`{"v":1,"id":"pod-0","joinAt":"yesterday"}`, `postgres: member record: joinAt "yesterday" is not an RFC 3339 time`},
			{`{"v":1,"id":"pod-0","leaveAt":"2026-11-02"}`, `postgres: member record: leaveAt "2026-11-02" is not an RFC 3339 time`},
		} {
			if _, err := decodeMember("pod-0", tc.json); err == nil || err.Error() != tc.want {
				t.Errorf("decodeMember(%s) = %v, want %s", tc.json, err, tc.want)
			}
		}
		for _, s := range []string{"", "not json", `{"v":1,"id":"pod-0"`, `[1]`, `{"v":"1","id":"pod-0"}`, `{"v":1,"id":"pod-0","meta":{"a":1}}`} {
			_, err := decodeMember("pod-0", s)
			var syntax *json.SyntaxError
			var typ *json.UnmarshalTypeError
			isJSON := errors.As(err, &syntax) || errors.As(err, &typ)
			if err == nil || !strings.HasPrefix(err.Error(), "postgres: member record: ") || !isJSON {
				t.Errorf("decodeMember(%q) = %v, want a JSON error", s, err)
			}
		}
	})
}

// members returns a Members of group g with timing T, poll interval pollInterval and then opts, on
// a new recorded *sql.DB of d, and its recorder and *sql.DB. It leaves when the test ends.
func (d *testDB) members(t *testing.T, g string, opts ...Option) (*Members, *recorder) {
	t.Helper()
	db, rec := d.open(t)
	m := NewMembers(db, g, append([]Option{WithTiming(T), WithPollInterval(pollInterval)}, opts...)...)
	if m.err != nil {
		t.Fatalf("NewMembers: %v", m.err)
	}
	t.Cleanup(func() { leaveAtEnd(t, m) })
	return m, rec
}

// join calls Join with member id at address addr, and fails the test on an error.
func join(t *testing.T, m *Members, id string) core.Member {
	t.Helper()
	self := core.Member{ID: id, Addr: id + ":7000", Meta: map[string]string{"zone": "z"}, Slot: -1}
	if err := m.Join(t.Context(), self); err != nil {
		t.Fatalf("Join(%s) = %v", id, err)
	}
	return self
}

// ids returns the IDs of the members of v.
func ids(v core.View) []string {
	var out []string
	for _, m := range v.Members {
		out = append(out, m.ID)
	}
	return out
}

// waitView receives views from ch until one satisfies ok, failing the test after within.
func waitView(t *testing.T, ch <-chan core.View, within time.Duration, what string, ok func(core.View) bool) core.View {
	t.Helper()
	timer := time.NewTimer(within)
	defer timer.Stop()
	var last core.View
	for {
		select {
		case v, open := <-ch:
			if !open {
				t.Fatalf("channel closed before a view with %s; last %v", what, ids(last))
			}
			last = v
			if ok(v) {
				return v
			}
		case <-timer.C:
			t.Fatalf("no view with %s within %v; last %d: %v", what, within, last.Version, ids(last))
		}
	}
}

// TestATPGS17Views checks PGS-510: a Members that never joins sees the members that joined, at
// once when they joined before its Watch; members are sorted by ID in byte order; each has the
// lowest slot its live incarnations hold, and the view carries the slot count and holders; a
// heartbeat alone makes no new view; and the channel keeps the newest view. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS17Views(t *testing.T) {
	d := newDB(t)
	g := group()
	a, _ := d.members(t, g)
	b, _ := d.members(t, g)
	join(t, a, "ä")
	join(t, b, "B")

	watcher, _ := d.members(t, g, WithPollInterval(time.Second))
	start := time.Now()
	ch, err := watcher.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	v := waitView(t, ch, time.Second, "both members", func(v core.View) bool { return len(v.Members) == 2 })
	if time.Since(start) > time.Second {
		t.Fatalf("both members seen after %v, want within 1s", time.Since(start))
	}
	if got := ids(v); !slices.Equal(got, []string{"B", "ä"}) || v.Version != 1 || v.Slots != 0 || v.SlotHolders != nil {
		t.Fatalf("first view %d: %v, %d slots %q; want version 1, [B ä] in byte order, no slots", v.Version, got, v.Slots, v.SlotHolders)
	}
	if !sameMember(v.Members[0], core.Member{ID: "B", Addr: "B:7000", Meta: map[string]string{"zone": "z"}, Slot: -1}) {
		t.Fatalf("member B = %+v", v.Members[0])
	}

	// A third member whose ID sorts between them in byte order, and slots held by sessions of B
	// and of "a", one of which has expired.
	c, _ := d.members(t, g)
	join(t, c, "a")
	s, _ := d.store(t, g)
	keepAlive(t, s, "B/1", T)
	keepAlive(t, s, "a/1", short)
	keepAlive(t, s, "a/2-not-a-member", T) // ends a/1, then holds slot 1 below
	setSlots(t, s, 3)
	claim(t, s, "a/2-not-a-member", 0)
	claim(t, s, "B/1", 1)
	v = waitView(t, ch, 3*time.Second, "B with slot 1, a with slot 0", func(v core.View) bool {
		return slices.Equal(ids(v), []string{"B", "a", "ä"}) && v.Slots == 3 && v.Members[0].Slot == 1 && v.Members[1].Slot == 0
	})
	if !slices.Equal(v.SlotHolders, []string{"a/2-not-a-member", "B/1", ""}) || v.Members[2].Slot != -1 {
		t.Fatalf("view %d: slot holders %q, ä's slot %d; want [a/2-not-a-member B/1 \"\"], -1", v.Version, v.SlotHolders, v.Members[2].Slot)
	}

	// Heartbeats alone make no new view.
	time.Sleep(3 * T.RetryPeriod)
	select {
	case v2 := <-ch:
		t.Fatalf("view %d after heartbeats alone: %v", v2.Version, ids(v2))
	default:
	}

	// Two quick changes: the channel holds only the newest.
	if err := c.SetDraining(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if err := a.Leave(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond) // more than two poll intervals of the watcher
	select {
	case v3 := <-ch:
		if !slices.Equal(ids(v3), []string{"B", "a"}) || !v3.Members[1].Draining || v3.Version <= v.Version {
			t.Fatalf("view %d: %v, want the newest view [B a] with a draining", v3.Version, ids(v3))
		}
	default:
		t.Fatal("no view after two changes")
	}
}

// TestATPGS18Heartbeat checks PGS-510's heartbeat and PGS-100's member liveness: a Members renews
// its row every RetryPeriod, each time live for LeaseDuration from now() of the database; when
// its *sql.DB closes, its member leaves the views of others once the row expires: from 3s to 4.5s
// after its last heartbeat with timing T. A row deleted behind its back comes back at the next
// heartbeat. The acceptance test's steps were written from the issue's text: the original text
// is unavailable.
func TestATPGS18Heartbeat(t *testing.T) {
	d := newDB(t)
	g := group()
	db, rec := d.open(t)
	a := NewMembers(db, g, WithTiming(T), WithPollInterval(pollInterval))
	// a's *sql.DB closes below, so Leave cannot delete its row: stop its loop instead.
	t.Cleanup(func() {
		a.mu.Lock()
		l := a.loop
		a.mu.Unlock()
		if l != nil {
			l.cancel()
			<-l.done
		}
	})
	var mu sync.Mutex
	var beats []time.Time
	rec.onStatement(func(q string) {
		if strings.HasPrefix(q, "UPDATE tenure_members") {
			mu.Lock()
			beats = append(beats, time.Now())
			mu.Unlock()
		}
	})
	join(t, a, "a")
	time.Sleep(4*T.RetryPeriod + T.RetryPeriod/2)
	mu.Lock()
	n := len(beats)
	mu.Unlock()
	if n < 3 || n > 5 {
		t.Fatalf("%d heartbeats in 4.5 RetryPeriods, want about 4", n)
	}
	var lease, span int64
	var live bool
	if err := d.raw.QueryRowContext(t.Context(), `SELECT lease_ms, (extract(epoch FROM expires_at - renewed_at) * 1000)::bigint,
		expires_at > now() FROM tenure_members WHERE grp = $1 AND id = 'a'`, g).Scan(&lease, &span, &live); err != nil {
		t.Fatal(err)
	}
	if lease != 3000 || span != 3000 || !live {
		t.Fatalf("row of a: lease_ms %d, expires_at − renewed_at %d ms, live %v; want 3000, 3000, true", lease, span, live)
	}

	// A row deleted behind a's back comes back.
	d.exec(t, "DELETE FROM tenure_members WHERE grp = $1", g)
	time.Sleep(T.RetryPeriod + 200*time.Millisecond)
	if n := d.countRows(t, "tenure_members", g); n != 1 {
		t.Fatalf("%d member rows after a heartbeat, want 1", n)
	}

	// The *sql.DB closes right after a heartbeat; another Members watches a leave.
	watcher, _ := d.members(t, g)
	ch, err := watcher.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitView(t, ch, time.Second, "a", func(v core.View) bool { return slices.Equal(ids(v), []string{"a"}) })
	beat := make(chan time.Time, 1)
	rec.onStatement(func(q string) {
		if strings.HasPrefix(q, "UPDATE tenure_members") {
			select {
			case beat <- time.Now():
			default:
			}
		}
	})
	t0 := <-beat
	time.Sleep(50 * time.Millisecond) // the heartbeat's statement completes
	_ = db.Close()
	waitView(t, ch, 6*time.Second, "no member", func(v core.View) bool { return len(v.Members) == 0 })
	gone := time.Since(t0)
	if gone < 3*time.Second || gone > 4500*time.Millisecond {
		t.Fatalf("a left the views %v after its last heartbeat, want 3s to 4.5s", gone)
	}
}

// TestATPGS19DrainingAndLeave checks PGS-530 and PGS-540: SetDraining before Join fails; setting
// the value Draining has runs no statement; a change reaches the views; Leave deletes the row,
// delivers the view without the member and closes every channel, after which Join, SetDraining
// and Watch return tenure.ErrClosed and Leave returns nil. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS19DrainingAndLeave(t *testing.T) {
	d := newDB(t)
	g := group()
	a, rec := d.members(t, g)
	b, _ := d.members(t, g)
	if err := a.SetDraining(t.Context(), true); errText(err) != "postgres: SetDraining: not joined" {
		t.Fatalf("SetDraining before Join = %s, want postgres: SetDraining: not joined", errText(err))
	}
	self := join(t, a, "a")
	join(t, b, "b")
	if err := a.Join(t.Context(), self); errText(err) != "postgres: Join: already joined" {
		t.Fatalf("Join again = %s, want postgres: Join: already joined", errText(err))
	}
	ch, err := a.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitView(t, ch, time.Second, "a and b", func(v core.View) bool { return len(v.Members) == 2 })

	rec.reset()
	if err := a.SetDraining(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if n := len(statementsLike(rec, "tenure_members (grp")); n != 0 {
		t.Fatalf("SetDraining(false) on a member that is not draining wrote %d times", n)
	}
	if err := a.SetDraining(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	waitView(t, ch, time.Second, "a draining", func(v core.View) bool { return v.Members[0].Draining })

	other, err := b.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Leave(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := d.countRows(t, "tenure_members", g); n != 1 {
		t.Fatalf("%d member rows after Leave, want 1", n)
	}
	last := waitView(t, ch, time.Second, "no a", func(v core.View) bool { return slices.Equal(ids(v), []string{"b"}) })
	if v, open := <-ch; open {
		t.Fatalf("view %d after the last view %d, want a closed channel", v.Version, last.Version)
	}
	waitView(t, other, time.Second, "no a on b", func(v core.View) bool { return slices.Equal(ids(v), []string{"b"}) })
	for name, err := range map[string]error{
		"Join":        a.Join(t.Context(), self),
		"SetDraining": a.SetDraining(t.Context(), false),
	} {
		if !errors.Is(err, tenure.ErrClosed) {
			t.Errorf("%s after Leave = %v, want tenure.ErrClosed", name, err)
		}
	}
	if _, err := a.Watch(t.Context()); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("Watch after Leave = %v, want tenure.ErrClosed", err)
	}
	rec.reset()
	if err := a.Leave(t.Context()); err != nil || rec.count() != 0 {
		t.Errorf("Leave again = %v with %d statements, want nil and none", err, rec.count())
	}

	// Leave before Join closes too, with no statement.
	c, crec := d.members(t, g)
	if err := c.Leave(t.Context()); err != nil || crec.count() != 0 {
		t.Fatalf("Leave before Join = %v with %d statements, want nil and none", err, crec.count())
	}
	if err := c.Join(t.Context(), core.Member{ID: "c", Slot: -1}); !errors.Is(err, tenure.ErrClosed) {
		t.Fatalf("Join after Leave = %v, want tenure.ErrClosed", err)
	}
}

// TestMembersArguments checks the context, configuration and argument checks of Members, with no
// statement.
func TestMembersArguments(t *testing.T) {
	db, rec := offlineDB(t)
	m := NewMembers(db, "g")
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	watchErr := func(_ <-chan core.View, err error) error { return err }
	long := strings.Repeat("m", 256)
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"Join canceled", m.Join(canceled, core.Member{}), "context canceled"},
		{"Join config", NewMembers(nil, "g").Join(ctx, core.Member{}), "postgres: nil database"},
		{"Join invalid", m.Join(ctx, core.Member{ID: "a/b"}), `postgres: Join: core: invalid member: ID "a/b" contains '/'`},
		{"Join long", m.Join(ctx, core.Member{ID: long}), `postgres: Join: invalid member ID "` + long + `": is longer than 255 bytes`},
		{"SetDraining canceled", m.SetDraining(canceled, true), "context canceled"},
		{"SetDraining config", NewMembers(db, "").SetDraining(ctx, true), `postgres: invalid group "": is empty`},
		{"Watch canceled", watchErr(m.Watch(canceled)), "context canceled"},
		{"Watch config", watchErr(NewMembers(nil, "g").Watch(ctx)), "postgres: nil database"},
		{"Leave canceled", m.Leave(canceled), "context canceled"},
		{"Leave config", NewMembers(nil, "g").Leave(ctx), "postgres: nil database"},
	}
	for _, tt := range tests {
		if got := errText(tt.err); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, got, tt.want)
		}
	}
	if !errors.Is(m.Join(ctx, core.Member{ID: "", Slot: -1}), core.ErrInvalidMember) {
		t.Error("Join with an empty ID does not wrap core.ErrInvalidMember")
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d statements ran, want 0", n)
	}
}

// gcMemberRows checks PGS-240 for member rows (AT-PGS-13): after a successful heartbeat, at most
// once per GC interval of the Members' clock, the Members deletes the group's rows that expired
// more than the interval and more than their own lease duration ago; GC off deletes nothing.
func gcMemberRows(t *testing.T, d *testDB) {
	seed := func(t *testing.T, g string) {
		for _, r := range []struct {
			id             string
			leaseMS, agoMS int64
		}{
			{"old", 1000, 6000},
			{"mid", 1000, 3000},
			{"long", 10000, 6000},
			{"recent", 3000, 2000},
		} {
			d.exec(t, `INSERT INTO tenure_members (grp, id, record, lease_ms, renewed_at, expires_at)
				VALUES ($1, $2, $3, $4::bigint, now() - ($4::bigint + $5::bigint) * interval '1 millisecond', now() - $5::bigint * interval '1 millisecond')`,
				g, r.id, encodeMember(core.Member{ID: r.id}), r.leaseMS, r.agoMS)
		}
	}
	left := func(t *testing.T, g string) string {
		var s string
		if err := d.raw.QueryRowContext(t.Context(), "SELECT coalesce(string_agg(id, ',' ORDER BY id), '') FROM tenure_members WHERE grp = $1", g).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, tt := range []struct {
		name string
		gc   time.Duration
		want string
	}{
		{"members/5s", 5 * time.Second, "live,long,mid,recent"},
		{"members/1s", time.Second, "live,long,recent"},
		{"members/off", 0, "live,long,mid,old,recent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := group()
			seed(t, g)
			m, rec := d.members(t, g, WithGC(tt.gc))
			var mu sync.Mutex
			clock := time.Now()
			m.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
			deletes := func() int { return len(statementsLike(rec, "DELETE FROM tenure_members")) }
			join(t, m, "live")
			deadline := time.Now().Add(2 * time.Second)
			for deletes() == 0 && tt.gc != 0 && time.Now().Before(deadline) {
				time.Sleep(50 * time.Millisecond)
			}
			time.Sleep(2 * T.RetryPeriod)
			if got := left(t, g); got != tt.want {
				t.Fatalf("rows after the first heartbeats: %s, want %s", got, tt.want)
			}
			if tt.gc == 0 {
				if n := deletes(); n != 0 {
					t.Fatalf("GC off ran %d DELETE statements", n)
				}
				return
			}
			if n := deletes(); n != 1 {
				t.Fatalf("%d DELETE statements within the interval, want 1", n)
			}
			mu.Lock()
			clock = clock.Add(tt.gc)
			mu.Unlock()
			time.Sleep(2 * T.RetryPeriod)
			if n := deletes(); n != 2 {
				t.Fatalf("%d DELETE statements after the interval, want 2", n)
			}
		})
	}
}

// TestATPGS02NoTimeArguments checks PGS-020: over a storetest and a membershiptest run, no
// statement of the package gets a time.Time argument; every duration goes as bigint
// milliseconds. The acceptance test's steps were written from the issue's text: the original
// text is unavailable.
func TestATPGS02NoTimeArguments(t *testing.T) {
	postgresURL(t)
	var mu sync.Mutex
	var recs []*recorder
	collect := func(r *recorder) {
		mu.Lock()
		defer mu.Unlock()
		recs = append(recs, r)
	}
	// The suites' cases are parallel subtests, which end before this cleanup runs.
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		total := 0
		for _, r := range recs {
			for _, s := range r.statements() {
				total++
				for i, a := range s.args {
					if _, ok := a.(time.Time); ok {
						t.Errorf("argument $%d of %q is a time.Time", i+1, s.query)
					}
				}
			}
		}
		if total == 0 {
			t.Error("no statement was recorded")
		}
		t.Logf("%d statements of %d recorders checked", total, len(recs))
	})
	t.Run("storetest", func(t *testing.T) {
		storetest.Run(t, func(t *testing.T) storetest.Fixture { return storeFixture(t, collect) })
	})
	t.Run("membershiptest", func(t *testing.T) {
		membershiptest.Run(t, func(t *testing.T, _ []string) membershiptest.Fixture { return membersFixture(t, collect) })
	})
}
