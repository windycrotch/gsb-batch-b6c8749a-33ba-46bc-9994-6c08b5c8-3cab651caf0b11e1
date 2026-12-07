// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure/core"
)

// errText returns err's text, or "nil".
func errText(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

// TestATETC01Construction checks ETC-010: NewStore and NewMembers report the first problem with
// their arguments, nil client, then the prefix, then each option in argument order, through
// every method, here CheckNames; and neither they nor CheckNames send a request, counted through
// wrappers on the client's KV, Lease and Watcher fields. The acceptance test's steps were written
// from the issue's text: the original text is unavailable.
func TestATETC01Construction(t *testing.T) {
	rec := &recorder{}
	c := offlineClient(rec)
	badTiming := core.Timing{RenewDeadline: time.Second, RetryPeriod: time.Second, SlotGrace: time.Second}
	slowRetry := core.DefaultTiming
	slowRetry.RetryPeriod = slowRetry.RenewDeadline
	maxLen := "/" + strings.Repeat("p", 1023)
	long := maxLen + "p"
	tests := []struct {
		name   string
		client *clientv3.Client
		prefix string
		opts   []Option
		want   string
	}{
		{name: "valid", client: c, prefix: "/tenure/orders"},
		{name: "valid options", client: c, prefix: "orders", opts: []Option{
			WithTiming(core.DefaultTiming), WithLogger(nil), {},
		}},
		{name: "longest prefix", client: c, prefix: maxLen},
		{name: "prefix with spaces and slashes", client: c, prefix: "a b//c"},
		{name: "nil client first", prefix: "", opts: []Option{WithTiming(badTiming)}, want: "etcd: nil client"},
		{name: "empty prefix", client: c, prefix: "", want: `etcd: invalid prefix "": is empty`},
		{name: "long prefix", client: c, prefix: long, want: `etcd: invalid prefix "` + long + `": is longer than 1024 bytes`},
		{name: "prefix not UTF-8", client: c, prefix: "/p\xff", want: `etcd: invalid prefix "/p\xff": is not valid UTF-8`},
		{name: "prefix with zero byte", client: c, prefix: "/p\x00", want: `etcd: invalid prefix "/p\x00": contains a zero byte`},
		{name: "prefix ending with slash", client: c, prefix: "/tenure/", want: `etcd: invalid prefix "/tenure/": ends with "/"`},
		{name: "slash alone", client: c, prefix: "/", want: `etcd: invalid prefix "/": ends with "/"`},
		{name: "prefix before options", client: c, prefix: "", opts: []Option{WithTiming(badTiming)}, want: `etcd: invalid prefix "": is empty`},
		{
			name: "WithTiming", client: c, prefix: "/t", opts: []Option{WithTiming(badTiming)},
			want: "etcd: WithTiming: core: invalid timing: LeaseDuration 0s must be in (0s, 24h0m0s]",
		},
		{
			name: "first option wins", client: c, prefix: "/t", opts: []Option{WithLogger(nil), WithTiming(slowRetry), WithTiming(badTiming)},
			want: "etcd: WithTiming: core: invalid timing: RenewDeadline 10s must be greater than 1.2 times RetryPeriod 10s",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := tt.want
			if want == "" {
				want = "nil"
			}
			s := NewStore(tt.client, tt.prefix, tt.opts...)
			if got := errText(s.CheckNames([]string{"a"}, "m0")); got != want {
				t.Errorf("NewStore: CheckNames = %s, want %s", got, want)
			}
			m := NewMembers(tt.client, tt.prefix, tt.opts...)
			if got := errText(m.CheckNames([]string{"a"}, "m0")); got != want {
				t.Errorf("NewMembers: CheckNames = %s, want %s", got, want)
			}
		})
	}
	if n := rec.count(); n != 0 {
		t.Errorf("the constructors and CheckNames sent %d requests, want 0: %v", n, rec.names())
	}
}

// TestOptions checks what the options set: the default Timing is core.DefaultTiming and WithTiming
// replaces it; the default logger and WithLogger(nil) discard, and WithLogger sets the logger
// it is given; a later valid option replaces an earlier one.
func TestOptions(t *testing.T) {
	c := offlineClient(&recorder{})
	timing := core.Timing{LeaseDuration: 3 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 500 * time.Millisecond, SlotGrace: 3 * time.Second}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if s := NewStore(c, "/t"); s.timing != core.DefaultTiming || s.logger == nil || s.logger.Handler() != slog.DiscardHandler {
		t.Errorf("defaults: timing %+v, logger %v; want core.DefaultTiming and a discarding logger", s.timing, s.logger)
	}
	m := NewMembers(c, "/t", WithTiming(core.DefaultTiming), WithTiming(timing), WithLogger(logger))
	if m.timing != timing || m.logger != logger {
		t.Errorf("WithTiming, WithLogger: timing %+v, logger %v; want %+v and the logger passed", m.timing, m.logger, timing)
	}
	if s := NewStore(c, "/t", WithLogger(logger), WithLogger(nil)); s.logger == nil || s.logger.Handler() != slog.DiscardHandler {
		t.Errorf("WithLogger(nil): logger %v, want a discarding logger", s.logger)
	}
}

// TestATETC03Names checks ETC-030's name rules: CheckNames of a Store reports the first space, in
// order, then the member ID that breaks them; CheckNames of a Members ignores spaces; and the
// rules of holders, shards, slots, slot counts and terms give their details. No request is sent.
// The acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATETC03Names(t *testing.T) {
	rec := &recorder{}
	c := offlineClient(rec)
	long := strings.Repeat("s", 256)
	maxLen := strings.Repeat("s", 255)
	checks := []struct {
		name   string
		spaces []string
		member string
		want   string // Store's
		mwant  string // Members', when it differs from want and the member ID is invalid
	}{
		{name: "valid", spaces: []string{"orders", "a.b-c_d", "a b", "ÄÖ", "term", maxLen}, member: "pod-0"},
		{name: "no spaces", member: "m"},
		{name: "members", spaces: []string{"members"}, member: "members"},
		{name: "empty space", spaces: []string{""}, member: "m", want: `etcd: invalid space "": is empty`},
		{name: "long space", spaces: []string{long}, member: "m", want: `etcd: invalid space "` + long + `": is longer than 255 bytes`},
		{name: "space not UTF-8", spaces: []string{"\xc3"}, member: "m", want: `etcd: invalid space "\xc3": is not valid UTF-8`},
		{name: "space with zero byte", spaces: []string{"a\x00"}, member: "m", want: `etcd: invalid space "a\x00": contains a zero byte`},
		{name: "space with slash", spaces: []string{"a/b"}, member: "m", want: `etcd: invalid space "a/b": contains "/"`},
		{name: "space of a slash", spaces: []string{"/"}, member: "m", want: `etcd: invalid space "/": contains "/"`},
		{name: "first bad space", spaces: []string{"ok", "slot", "a/b"}, member: "m", want: `etcd: invalid space "slot": is reserved`},
		{
			name: "spaces before member", spaces: []string{"a/b"}, member: "", want: `etcd: invalid space "a/b": contains "/"`,
			mwant: `etcd: invalid member ID "": is empty`,
		},
		{name: "generation", spaces: []string{"generation"}, member: "m", want: `etcd: invalid space "generation": is reserved`},
		{name: "member", spaces: []string{"member"}, member: "m", want: `etcd: invalid space "member": is reserved`},
		{name: "request", spaces: []string{"request"}, member: "m", want: `etcd: invalid space "request": is reserved`},
		{name: "slot", spaces: []string{"slot"}, member: "m", want: `etcd: invalid space "slot": is reserved`},
		{name: "slots", spaces: []string{"slots"}, member: "m", want: `etcd: invalid space "slots": is reserved`},
		{name: "not reserved", spaces: []string{"members", "Slot", "slots2"}, member: "m"},
		{name: "empty member", member: "", want: `etcd: invalid member ID "": is empty`},
		{name: "member with slash", member: "m/1", want: `etcd: invalid member ID "m/1": contains "/"`},
		{name: "long member", member: long, want: `etcd: invalid member ID "` + long + `": is longer than 255 bytes`},
		{name: "member with zero byte", member: "m\x00", want: `etcd: invalid member ID "m\x00": contains a zero byte`},
		{name: "member not UTF-8", member: "\xff", want: `etcd: invalid member ID "\xff": is not valid UTF-8`},
	}
	for _, ch := range checks {
		t.Run(ch.name, func(t *testing.T) {
			want := ch.want
			if want == "" {
				want = "nil"
			}
			if got := errText(NewStore(c, "/g").CheckNames(ch.spaces, ch.member)); got != want {
				t.Errorf("Store.CheckNames(%q, %q) = %s, want %s", ch.spaces, ch.member, got, want)
			}
			switch {
			case memberDetail(ch.member) == "":
				want = "nil"
			case ch.mwant != "":
				want = ch.mwant
			}
			if got := errText(NewMembers(c, "/g").CheckNames(ch.spaces, ch.member)); got != want {
				t.Errorf("Members.CheckNames(%q, %q) = %s, want %s", ch.spaces, ch.member, got, want)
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
		{"holder with a space", holderDetail("pod 0/1"), ""},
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
	if got, want := argError("Acquire", "space", "a/b", `contains "/"`).Error(), `etcd: Acquire: invalid space "a/b": contains "/"`; got != want {
		t.Errorf("argError = %s, want %s", got, want)
	}
	if got, want := argError("Acquire", "shard", -1, "is negative").Error(), "etcd: Acquire: invalid shard -1: is negative"; got != want {
		t.Errorf("argError = %s, want %s", got, want)
	}
	if memberOf("a/b/c") != "a" || memberOf("a") != "a" {
		t.Errorf("memberOf(a/b/c), memberOf(a) = %q, %q, want a, a", memberOf("a/b/c"), memberOf("a"))
	}
	if n := rec.count(); n != 0 {
		t.Errorf("CheckNames sent %d requests, want 0: %v", n, rec.names())
	}
}
