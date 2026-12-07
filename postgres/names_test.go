// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// offlineDB returns a *sql.DB through the recording driver whose server does not exist, and its
// recorder: any statement fails, and none may run.
func offlineDB(t *testing.T) (*sql.DB, *recorder) {
	t.Helper()
	rec, db := openRecorded(t, "postgres://tenure@127.0.0.1:1/none?connect_timeout=1")
	return db, rec
}

// errText returns err's text, or "nil".
func errText(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

// TestATPGS03Construction checks PGS-030: NewStore and NewMembers report the first problem with
// their arguments, nil database, then the group, then each option in argument order, through
// every method, here CheckNames; and they run no statement. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS03Construction(t *testing.T) {
	db, rec := offlineDB(t)
	long := strings.Repeat("g", 256)
	badTiming := core.Timing{RenewDeadline: time.Second, RetryPeriod: time.Second, SlotGrace: time.Second}
	tests := []struct {
		name  string
		db    *sql.DB
		group string
		opts  []Option
		want  string
	}{
		{name: "valid", db: db, group: "orders"},
		{name: "valid options", db: db, group: "orders", opts: []Option{
			WithTiming(core.DefaultTiming), WithPollInterval(time.Millisecond), WithGC(0), WithLogger(nil), {},
		}},
		{name: "nil database first", group: "", opts: []Option{WithGC(-1)}, want: "postgres: nil database"},
		{name: "empty group", db: db, group: "", want: `postgres: invalid group "": is empty`},
		{name: "long group", db: db, group: long, want: `postgres: invalid group "` + long + `": is longer than 255 bytes`},
		{name: "group not UTF-8", db: db, group: "g\xff", want: `postgres: invalid group "g\xff": is not valid UTF-8`},
		{name: "group with zero byte", db: db, group: "g\x00", want: `postgres: invalid group "g\x00": contains a zero byte`},
		{name: "group before options", db: db, group: "", opts: []Option{WithGC(-1)}, want: `postgres: invalid group "": is empty`},
		{
			name: "WithTiming", db: db, group: "orders", opts: []Option{WithTiming(badTiming)},
			want: "postgres: WithTiming: core: invalid timing: LeaseDuration 0s must be in (0s, 24h0m0s]",
		},
		{
			name: "WithPollInterval", db: db, group: "orders", opts: []Option{WithPollInterval(0)},
			want: "postgres: WithPollInterval(0s): want more than 0",
		},
		{
			name: "WithGC", db: db, group: "orders", opts: []Option{WithGC(-time.Second)},
			want: "postgres: WithGC(-1s): want 0 or more",
		},
		{
			name: "first option wins", db: db, group: "orders", opts: []Option{WithPollInterval(-1), WithGC(-1)},
			want: "postgres: WithPollInterval(-1ns): want more than 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := tt.want
			if want == "" {
				want = "nil"
			}
			s := NewStore(tt.db, tt.group, tt.opts...)
			if got := errText(s.CheckNames([]string{"a"}, "m0")); got != want {
				t.Errorf("NewStore: CheckNames = %s, want %s", got, want)
			}
			m := NewMembers(tt.db, tt.group, tt.opts...)
			if got := errText(m.CheckNames([]string{"a"}, "m0")); got != want {
				t.Errorf("NewMembers: CheckNames = %s, want %s", got, want)
			}
		})
	}
	if n := rec.count(); n != 0 {
		t.Errorf("the constructors and CheckNames ran %d statements, want 0: %v", n, rec.statements())
	}
}

// TestATPGS03Names checks PGS-040's name rules: CheckNames of a Store and of a Members reports the
// first space, in order, then the member ID that breaks them, and the rules of holders, shards,
// slots, slot counts and terms give their details. No statement runs. The acceptance test's
// steps were written from the issue's text: the original text is unavailable.
func TestATPGS03Names(t *testing.T) {
	db, rec := offlineDB(t)
	long := strings.Repeat("s", 256)
	maxLen := strings.Repeat("s", 255)
	checks := []struct {
		name   string
		spaces []string
		member string
		want   string
	}{
		{name: "valid", spaces: []string{"orders", "a.b-c_d", "ÄÖ", maxLen}, member: "pod-0"},
		{name: "no spaces", member: "m"},
		{name: "empty space", spaces: []string{""}, member: "m", want: `postgres: invalid space "": is empty`},
		{name: "long space", spaces: []string{long}, member: "m", want: `postgres: invalid space "` + long + `": is longer than 255 bytes`},
		{name: "space not UTF-8", spaces: []string{"\xc3"}, member: "m", want: `postgres: invalid space "\xc3": is not valid UTF-8`},
		{name: "space with zero byte", spaces: []string{"a\x00"}, member: "m", want: `postgres: invalid space "a\x00": contains a zero byte`},
		{name: "space with slash", spaces: []string{"a/b"}, member: "m", want: `postgres: invalid space "a/b": contains "/"`},
		{name: "first bad space", spaces: []string{"ok", "slot", "a/b"}, member: "", want: `postgres: invalid space "slot": is reserved`},
		{name: "generation", spaces: []string{"generation"}, member: "m", want: `postgres: invalid space "generation": is reserved`},
		{name: "member", spaces: []string{"member"}, member: "m", want: `postgres: invalid space "member": is reserved`},
		{name: "request", spaces: []string{"request"}, member: "m", want: `postgres: invalid space "request": is reserved`},
		{name: "slots", spaces: []string{"slots"}, member: "m", want: `postgres: invalid space "slots": is reserved`},
		{name: "not reserved", spaces: []string{"members", "Slot"}, member: "m"},
		{name: "empty member", member: "", want: `postgres: invalid member ID "": is empty`},
		{name: "member with slash", member: "m/1", want: `postgres: invalid member ID "m/1": contains "/"`},
		{name: "long member", member: long, want: `postgres: invalid member ID "` + long + `": is longer than 255 bytes`},
		{name: "member with zero byte", member: "m\x00", want: `postgres: invalid member ID "m\x00": contains a zero byte`},
		{name: "member not UTF-8", member: "\xff", want: `postgres: invalid member ID "\xff": is not valid UTF-8`},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			want := c.want
			if want == "" {
				want = "nil"
			}
			if got := errText(NewStore(db, "g").CheckNames(c.spaces, c.member)); got != want {
				t.Errorf("Store.CheckNames(%q, %q) = %s, want %s", c.spaces, c.member, got, want)
			}
			if got := errText(NewMembers(db, "g").CheckNames(c.spaces, c.member)); got != want {
				t.Errorf("Members.CheckNames(%q, %q) = %s, want %s", c.spaces, c.member, got, want)
			}
		})
	}

	details := []struct {
		name string
		got  string
		want string
	}{
		{"holder with incarnation", holderDetail("pod-0/1"), ""},
		{"holder without slash", holderDetail("pod-0"), ""},
		{"holder with slashes", holderDetail("pod-0/a/b"), ""},
		{"empty holder", holderDetail(""), "is empty"},
		{"holder with empty member", holderDetail("/1"), `member ID "" is empty`},
		{"long holder", holderDetail(strings.Repeat("h", 256)), "is longer than 255 bytes"},
		{"holder with zero byte", holderDetail("m/\x00"), "contains a zero byte"},
		{"holder not UTF-8", holderDetail("m/\xff"), "is not valid UTF-8"},
		{"shard 0", shardDetail(0), ""},
		{"shard -1", shardDetail(-1), "is negative"},
		{"slot 0", slotDetail(0), ""},
		{"slot 9999", slotDetail(9999), ""},
		{"slot -1", slotDetail(-1), "is negative"},
		{"slot 10000", slotDetail(10000), "is above 9999"},
		{"count 0", countDetail(0), ""},
		{"count 10000", countDetail(10000), ""},
		{"count -1", countDetail(-1), "is negative"},
		{"count 10001", countDetail(10001), "is above 10000"},
		{"term 1", termDetail(1), ""},
		{"term 0", termDetail(0), "is 0"},
	}
	for _, d := range details {
		if d.got != d.want {
			t.Errorf("%s: detail %q, want %q", d.name, d.got, d.want)
		}
	}
	if got, want := argError("Acquire", "space", "a/b", `contains "/"`).Error(), `postgres: Acquire: invalid space "a/b": contains "/"`; got != want {
		t.Errorf("argError = %s, want %s", got, want)
	}
	if got, want := argError("Acquire", "shard", -1, "is negative").Error(), "postgres: Acquire: invalid shard -1: is negative"; got != want {
		t.Errorf("argError = %s, want %s", got, want)
	}
	if memberOf("a/b/c") != "a" || memberOf("a") != "a" {
		t.Errorf("memberOf(a/b/c), memberOf(a) = %q, %q, want a, a", memberOf("a/b/c"), memberOf("a"))
	}
	if n := rec.count(); n != 0 {
		t.Errorf("CheckNames ran %d statements, want 0", n)
	}
}
