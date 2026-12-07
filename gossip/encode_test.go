// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"encoding/binary"
	"encoding/hex"
	"maps"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
)

// goldenMember is AT-GSP-02's member: every field the encoding carries is set, so its 46 bytes
// show each of them. ID is memberlist's node name and Slot is not encoded.
var goldenMember = core.Member{
	ID:       "m1",
	Addr:     "10.0.0.17:7000",
	Meta:     map[string]string{"zone": "z1", "rack": "r7"},
	Draining: true,
	Slot:     3,
	JoinAt:   time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
	LeaveAt:  time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC),
}

// goldenHex is the encoding of goldenMember, field by field. The times are the zigzag varints
// of 1793491200000 and 1793577600000 Unix milliseconds, computed outside Go.
var goldenHex = strings.Join([]string{
	"01", // version 1
	"07", // flags: Draining, JoinAt, LeaveAt
	"0e" + hex.EncodeToString([]byte("10.0.0.17:7000")), // Addr
	"80a0bfc6b268", // JoinAt
	"8090f298b368", // LeaveAt
	"02",           // two Meta entries, in key order
	"04" + hex.EncodeToString([]byte("rack")) + "02" + hex.EncodeToString([]byte("r7")),
	"04" + hex.EncodeToString([]byte("zone")) + "02" + hex.EncodeToString([]byte("z1")),
}, "")

// TestATGSP02EncodingGolden pins the version-1 encoding: AT-GSP-02's 46 bytes, and the zero
// member's 01 00 00 00.
func TestATGSP02EncodingGolden(t *testing.T) {
	got := gossip.EncodeMember(goldenMember)
	if len(got) != 46 {
		t.Errorf("len(EncodeMember(golden)) = %d, want 46", len(got))
	}
	if h := hex.EncodeToString(got); h != goldenHex {
		t.Errorf("EncodeMember(golden) = %s, want %s", h, goldenHex)
	}
	if h := hex.EncodeToString(gossip.EncodeMember(core.Member{})); h != "01000000" {
		t.Errorf("EncodeMember(zero) = %s, want 01000000", h)
	}
	// A Slot, an ID and a nil or empty Meta change nothing.
	if h := hex.EncodeToString(gossip.EncodeMember(core.Member{ID: "x", Slot: 7, Meta: map[string]string{}})); h != "01000000" {
		t.Errorf("EncodeMember(ID, Slot, empty Meta) = %s, want 01000000", h)
	}

	// The zero member decodes with no Meta map at all.
	if z, err := gossip.DecodeMember("m0", mustHex(t, "01000000")); err != nil || z.Meta != nil || z.Slot != -1 {
		t.Errorf("DecodeMember(01000000) = %+v, %v; want Meta nil and Slot -1", z, err)
	}

	m, err := gossip.DecodeMember("m1", mustHex(t, goldenHex))
	if err != nil {
		t.Fatalf("DecodeMember(golden) = %v", err)
	}
	want := goldenMember
	want.Slot = -1
	if !sameMember(m, want) {
		t.Errorf("DecodeMember(golden) = %+v, want %+v", m, want)
	}
	if m.JoinAt.Location() != time.UTC || m.LeaveAt.Location() != time.UTC {
		t.Errorf("DecodeMember(golden) times in %v and %v, want UTC", m.JoinAt.Location(), m.LeaveAt.Location())
	}
}

// TestATGSP03Decoding checks decoding: seeded round trips, forward compatibility and every
// rejection.
func TestATGSP03Decoding(t *testing.T) {
	t.Run("round trips", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(3, 3)) //nolint:gosec // G404: a test's seeded members.
		for i := range 1000 {
			m := randomMember(rng)
			got, err := gossip.DecodeMember(m.ID, gossip.EncodeMember(m))
			if err != nil {
				t.Fatalf("round trip %d: DecodeMember = %v for %+v", i, err, m)
			}
			want := m
			want.Slot = -1
			want.JoinAt = truncMilli(m.JoinAt)
			want.LeaveAt = truncMilli(m.LeaveAt)
			if !sameMember(got, want) {
				t.Fatalf("round trip %d: got %+v, want %+v", i, got, want)
			}
		}
	})

	t.Run("forward compatible", func(t *testing.T) {
		base := gossip.EncodeMember(goldenMember)
		want := goldenMember
		want.Slot = -1
		later := func(edit func(b []byte) []byte) []byte { return edit(append([]byte(nil), base...)) }
		cases := map[string][]byte{
			"version 2":     later(func(b []byte) []byte { b[0] = 2; return b }),
			"version 255":   later(func(b []byte) []byte { b[0] = 255; return b }),
			"unknown flags": later(func(b []byte) []byte { b[1] |= 0xf8; return b }),
			"trailing":      later(func(b []byte) []byte { return append(b, 0x05, 0xff, 0x00) }),
			"all three":     later(func(b []byte) []byte { b[0], b[1] = 9, b[1]|0x08; return append(b, 0x2a) }),
		}
		for name, data := range cases {
			got, err := gossip.DecodeMember("m1", data)
			if err != nil {
				t.Errorf("%s: DecodeMember(%x) = %v, want no error", name, data, err)
				continue
			}
			if !sameMember(got, want) {
				t.Errorf("%s: DecodeMember(%x) = %+v, want %+v", name, data, got, want)
			}
		}
	})

	t.Run("rejections", func(t *testing.T) {
		const (
			empty     = "gossip: member data: empty"
			version0  = "gossip: member data: version 0"
			truncated = "gossip: member data: truncated"
			overlong  = "gossip: member data: varint overflows 64 bits"
			pastEnd   = "gossip: member data: length past the end"
			keyOrder  = "gossip: member data: keys of Meta not strictly ascending"
		)
		cases := []struct {
			name, hex, want string
		}{
			{"nil", "", empty},
			{"version 0", "00000000", version0},
			{"version 0 alone", "00", version0},
			{"version only", "01", truncated},
			{"no Addr", "0100", truncated},
			{"Addr length cut", "010080", truncated},
			{"Addr past the end", "01000561", pastEnd},
			{"Addr length overlong", "0100ffffffffffffffffff7f", overlong},
			{"Addr length 11 bytes", "0100" + strings.Repeat("80", 10) + "00", overlong},
			{"JoinAt missing", "01020000", truncated},
			{"JoinAt cut", "010200ff", truncated},
			{"JoinAt overlong", "010200ffffffffffffffffffff01", overlong},
			{"LeaveAt missing", "01040000", truncated},
			{"no Meta count", "010000", truncated},
			{"Meta entry missing", "01000001", truncated},
			{"Meta count without entries", "010000ffffffff0f", truncated},
			{"Meta count of 2^64-1", "010000ffffffffffffffffff01", truncated},
			{"Meta key past the end", "0100000105", pastEnd},
			{"Meta value missing", "010000010161", truncated},
			{"Meta value past the end", "01000001016102", pastEnd},
			{"Meta keys descending", "010000020162000161", keyOrder},
			{"Meta keys duplicate", "01000002016100016100", keyOrder},
			{"Meta empty key twice", "0100000200000000", keyOrder},
		}
		for _, tc := range cases {
			m, err := gossip.DecodeMember("m0", mustHex(t, tc.hex))
			if err == nil || err.Error() != tc.want {
				t.Errorf("%s: DecodeMember(%s) = %+v, %v; want error %q", tc.name, tc.hex, m, err, tc.want)
			}
		}
	})
}

// randomMember returns a member with random data: times anywhere from 1900 to 2200, Meta keys
// and values of random bytes, including empty ones.
func randomMember(rng *rand.Rand) core.Member {
	m := core.Member{
		ID:       "m" + randomString(rng, 1+rng.IntN(5)),
		Addr:     randomString(rng, rng.IntN(30)),
		Draining: rng.IntN(2) == 0,
		Slot:     rng.IntN(5) - 1,
	}
	lo := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	hi := time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	zones := []*time.Location{time.UTC, time.FixedZone("x", 5*3600+1800), time.FixedZone("y", -7*3600)}
	randomTime := func() time.Time {
		if rng.IntN(4) == 0 {
			return time.Time{}
		}
		t := time.UnixMilli(lo + rng.Int64N(hi-lo)).Add(time.Duration(rng.IntN(int(time.Millisecond))))
		return t.In(zones[rng.IntN(len(zones))])
	}
	m.JoinAt, m.LeaveAt = randomTime(), randomTime()
	if n := rng.IntN(6); n > 0 {
		m.Meta = make(map[string]string, n)
		for range n {
			m.Meta[randomString(rng, rng.IntN(6))] = randomString(rng, rng.IntN(20))
		}
	}
	return m
}

// randomString returns n random bytes, not necessarily UTF-8.
func randomString(rng *rand.Rand, n int) string {
	b := make([]byte, 8*(n/8+1))
	for i := 0; i < len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], rng.Uint64())
	}
	return string(b[:n])
}

// truncMilli returns t floored to the millisecond, in UTC, or the zero time.
func truncMilli(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// sameMember reports whether a and b are equal: times with Equal, Meta by content.
func sameMember(a, b core.Member) bool {
	return a.ID == b.ID && a.Addr == b.Addr && a.Draining == b.Draining && a.Slot == b.Slot &&
		maps.Equal(a.Meta, b.Meta) && a.JoinAt.Equal(b.JoinAt) && a.LeaveAt.Equal(b.LeaveAt) &&
		a.JoinAt.IsZero() == b.JoinAt.IsZero() && a.LeaveAt.IsZero() == b.LeaveAt.IsZero()
}

// mustHex decodes s.
func mustHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// FuzzDecodeMember checks that decoding never panics, that every rejection reads "gossip: member
// data: <reason>", and that a member it accepts encodes to data that decodes to the same member.
func FuzzDecodeMember(f *testing.F) {
	f.Add(mustHex(f, goldenHex))
	f.Add(mustHex(f, "01000000"))
	f.Add(mustHex(f, "09ff0161020304020000"))
	f.Add(mustHex(f, "010000020162000161"))
	f.Add(mustHex(f, "010200ffffffffffffffffff0100"))
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := gossip.DecodeMember("m0", data)
		if err != nil {
			if !strings.HasPrefix(err.Error(), "gossip: member data: ") {
				t.Fatalf("DecodeMember(%x) = %v, want a gossip: member data: error", data, err)
			}
			return
		}
		if m.ID != "m0" || m.Slot != -1 {
			t.Fatalf("DecodeMember(%x) = ID %q, Slot %d; want m0 and -1", data, m.ID, m.Slot)
		}
		enc := gossip.EncodeMember(m)
		again, err := gossip.DecodeMember("m0", enc)
		if err != nil || !sameMember(again, m) {
			t.Fatalf("DecodeMember(%x) = %+v, which encodes to %x and decodes to %+v, %v", data, m, enc, again, err)
		}
	})
}
