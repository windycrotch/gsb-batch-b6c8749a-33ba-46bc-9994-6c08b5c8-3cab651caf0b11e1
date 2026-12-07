// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"math"
	"strconv"
	"testing"

	"github.com/hmdsefi/tenure/core"
)

// TestKeys checks ETC-020: every key and value of the layout round-trips through its builder and
// its parser; keys of another form do not parse; and a value with a sign, a leading zero, a zero
// term or anything else out of form is malformed with `etcd: key <key>: invalid value "<v>"`.
func TestKeys(t *testing.T) {
	const p = "/t/g"
	maxShard := strconv.Itoa(math.MaxInt)

	// The builders' forms.
	forms := []struct{ got, want string }{
		{sessionPrefix(p), "/t/g/session/"},
		{sessionKey(p, "pod-0/1"), "/t/g/session/pod-0/1"},
		{sessionKey(p, "pod-0"), "/t/g/session/pod-0"},
		{incarnationPrefix(p, "pod-0"), "/t/g/session/pod-0/"},
		{shardPrefix(p), "/t/g/shard/"},
		{spacePrefix(p, "x"), "/t/g/shard/x/"},
		{holderKey(p, "x", 0), "/t/g/shard/x/0"},
		{holderKey(p, "x", math.MaxInt), "/t/g/shard/x/" + maxShard},
		{termKey(p, "x", 12), "/t/g/shard/x/12/term"},
		{slotsKey(p), "/t/g/slots"},
		{slotPrefix(p), "/t/g/slot/"},
		{slotKey(p, 0), "/t/g/slot/0"},
		{slotKey(p, 9999), "/t/g/slot/9999"},
		{memberPrefix(p), "/t/g/member/"},
		{memberKey(p, "pod-0"), "/t/g/member/pod-0"},
		{recordValue(7, "pod-0/1"), "7 pod-0/1"},
		{recordValue(math.MaxUint64, "a b/c"), "18446744073709551615 a b/c"},
		{clearedValue(7), "7"},
		{countValue(0), "0"},
		{countValue(10000), "10000"},
		{slotValue("pod-0/1"), "pod-0/1"},
		{sessionValue, ""},
		{sessionKey("/q", "a"), "/q/session/a"},
		{slotKey("/q", 1), "/q/slot/1"},
	}
	for _, f := range forms {
		if f.got != f.want {
			t.Errorf("built %q, want %q", f.got, f.want)
		}
	}

	// Keys round-trip; other keys do not parse.
	for _, h := range []string{"pod-0/1", "pod-0", "a b/c/d", "ÄÖ/1"} {
		if got, ok := parseSessionKey(p, sessionKey(p, h)); !ok || got != h {
			t.Errorf("parseSessionKey(sessionKey(%q)) = %q, %v", h, got, ok)
		}
	}
	for _, k := range []string{"/t/g/session/", "/t/g/session//1", "/t/g/session/a\x00", "/t/g/shard/x/0", "/t/gg/session/a", "/t/session/a"} {
		if got, ok := parseSessionKey(p, k); ok {
			t.Errorf("parseSessionKey(%q) = %q, true, want no session key", k, got)
		}
	}
	for _, want := range []shardKey{{"x", 0, false}, {"x", 0, true}, {"a b", 12, false}, {"term", math.MaxInt, true}} {
		k := holderKey(p, want.space, want.shard)
		if want.term {
			k = termKey(p, want.space, want.shard)
		}
		if got, ok := parseShardKey(p, k); !ok || got != want {
			t.Errorf("parseShardKey(%q) = %+v, %v, want %+v", k, got, ok, want)
		}
	}
	for _, k := range []string{
		"/t/g/shard/x", "/t/g/shard/x/", "/t/g/shard//0", "/t/g/shard/x/-1", "/t/g/shard/x/+1", "/t/g/shard/x/01",
		"/t/g/shard/x/1a", "/t/g/shard/x/" + maxShard + "0", "/t/g/shard/x/9223372036854775808",
		"/t/g/shard/x/0/split", "/t/g/shard/x/0/term/", "/t/g/shard/x/0/", "/t/g/shard/x/term",
		"/t/g/shard/slot/0", "/t/g/shard/x\x00/0", "/t/g/session/x/0", "/t/gg/shard/x/0",
	} {
		if got, ok := parseShardKey(p, k); ok {
			t.Errorf("parseShardKey(%q) = %+v, true, want no shard key", k, got)
		}
	}
	for _, n := range []int{0, 1, 10, 9999} {
		if got, ok := parseSlotKey(p, slotKey(p, n)); !ok || got != n {
			t.Errorf("parseSlotKey(slotKey(%d)) = %d, %v", n, got, ok)
		}
	}
	for _, k := range []string{"/t/g/slot/", "/t/g/slot/-1", "/t/g/slot/+1", "/t/g/slot/01", "/t/g/slot/10000", "/t/g/slot/1/", "/t/g/slots", "/t/gg/slot/1"} {
		if got, ok := parseSlotKey(p, k); ok {
			t.Errorf("parseSlotKey(%q) = %d, true, want no slot key", k, got)
		}
	}
	for _, id := range []string{"pod-0", "a b", "ÄÖ"} {
		if got, ok := parseMemberKey(p, memberKey(p, id)); !ok || got != id {
			t.Errorf("parseMemberKey(memberKey(%q)) = %q, %v", id, got, ok)
		}
	}
	for _, k := range []string{"/t/g/member/", "/t/g/member/a/1", "/t/g/member/\xff", "/t/g/session/a", "/t/gg/member/a"} {
		if got, ok := parseMemberKey(p, k); ok {
			t.Errorf("parseMemberKey(%q) = %q, true, want no member key", k, got)
		}
	}

	// Values round-trip.
	hk, tk := holderKey(p, "x", 0), termKey(p, "x", 0)
	for _, r := range []struct {
		term   core.Term
		holder string
	}{{1, "pod-0/1"}, {math.MaxUint64, "a b/c d"}, {1 << 62, "m"}} {
		v := recordValue(r.term, r.holder)
		if term, holder, err := parseHolderValue(hk, v); err != nil || term != r.term || holder != r.holder {
			t.Errorf("parseHolderValue(%q) = %d, %q, %v", v, term, holder, err)
		}
		if term, holder, err := parseTermValue(tk, v); err != nil || term != r.term || holder != r.holder {
			t.Errorf("parseTermValue(%q) = %d, %q, %v", v, term, holder, err)
		}
		v = clearedValue(r.term)
		if term, holder, err := parseTermValue(tk, v); err != nil || term != r.term || holder != "" {
			t.Errorf("parseTermValue(%q) = %d, %q, %v", v, term, holder, err)
		}
	}
	for _, n := range []int{0, 1, 10, 10000} {
		if got, err := parseCountValue(slotsKey(p), countValue(n)); err != nil || got != n {
			t.Errorf("parseCountValue(%q) = %d, %v", countValue(n), got, err)
		}
	}
	if got, err := parseSlotValue(slotKey(p, 3), slotValue("pod-0/1")); err != nil || got != "pod-0/1" {
		t.Errorf("parseSlotValue(pod-0/1) = %q, %v", got, err)
	}
	if err := parseSessionValue(sessionKey(p, "a/1"), sessionValue); err != nil {
		t.Errorf("parseSessionValue(%q) = %v", sessionValue, err)
	}

	// Malformed values.
	type parse func(key, v string) error
	holderValue := func(key, v string) error { _, _, err := parseHolderValue(key, v); return err }
	termValue := func(key, v string) error { _, _, err := parseTermValue(key, v); return err }
	count := func(key, v string) error { _, err := parseCountValue(key, v); return err }
	slot := func(key, v string) error { _, err := parseSlotValue(key, v); return err }
	bad := []struct {
		name  string
		parse parse
		key   string
		vals  []string
	}{
		{"holder value", holderValue, hk, []string{
			"", "7", "7 ", " 7 a", "0 a", "00 a", "07 a", "+7 a", "-7 a", "x a", "7 /1", "7 a\x00",
			"18446744073709551616 a", "7\ta", "7 \xff",
		}},
		{"term value", termValue, tk, []string{
			"", "0", "00", "07", "+7", "-7", " 7", "7 ", "0 a", "x", "18446744073709551616", "7 /1", "1e3",
		}},
		{"slot count", count, slotsKey(p), []string{"", "-1", "+1", "01", "00", "10001", "1 ", "x", "99999999999999999999"}},
		{"slot holder", slot, slotKey(p, 0), []string{"", "/1", "a\x00", "\xff"}},
		{"session", parseSessionValue, sessionKey(p, "a/1"), []string{"x", " "}},
	}
	for _, b := range bad {
		for _, v := range b.vals {
			want := "etcd: key " + b.key + ": invalid value " + strconv.Quote(v)
			if got := errText(b.parse(b.key, v)); got != want {
				t.Errorf("%s %q: error %s, want %s", b.name, v, got, want)
			}
		}
	}
	if got, want := errText(invalidValue("/t/g/slots", "x")), `etcd: key /t/g/slots: invalid value "x"`; got != want {
		t.Errorf("invalidValue = %s, want %s", got, want)
	}
}
