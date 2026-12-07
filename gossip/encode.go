// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// Member data (GSP-100 to GSP-130).
//
// A member travels in memberlist's node metadata in this binary layout, version 1; every varint
// is from encoding/binary:
//
//	1 byte           version, 1
//	1 byte           flags: 0x01 Draining, 0x02 JoinAt present, 0x04 LeaveAt present
//	uvarint + bytes  Addr
//	varint           JoinAt in Unix milliseconds, only with flag 0x02
//	varint           LeaveAt in Unix milliseconds, only with flag 0x04
//	uvarint          number of Meta entries
//	per entry        uvarint key length, key, uvarint value length, value; keys in byte order
//
// ID is memberlist's node name and is not encoded; Slot decodes as -1. Times keep millisecond
// precision, floored, and decode in UTC. The zero member encodes as 01 00 00 00.
//
// Decoding is forward compatible (GSP-110): it accepts any version from 1 up and reads the
// version-1 fields, ignores flag bits it does not know and bytes after the Meta entries. It
// rejects empty data, version 0, a truncated or overlong varint, a length past the end, and Meta
// keys that are not strictly ascending.

// dataVersion is the version Membership writes.
const dataVersion = 1

// Flag bits of the second byte.
const (
	flagDraining = 0x01
	flagJoinAt   = 0x02
	flagLeaveAt  = 0x04
)

// encodeMember returns the version-1 encoding of m. m.ID and m.Slot are not encoded.
func encodeMember(m core.Member) []byte {
	var flags byte
	if m.Draining {
		flags |= flagDraining
	}
	if !m.JoinAt.IsZero() {
		flags |= flagJoinAt
	}
	if !m.LeaveAt.IsZero() {
		flags |= flagLeaveAt
	}
	b := []byte{dataVersion, flags}
	b = appendBytes(b, m.Addr)
	if !m.JoinAt.IsZero() {
		b = binary.AppendVarint(b, m.JoinAt.UnixMilli())
	}
	if !m.LeaveAt.IsZero() {
		b = binary.AppendVarint(b, m.LeaveAt.UnixMilli())
	}
	b = binary.AppendUvarint(b, uint64(len(m.Meta)))
	for _, k := range slices.Sorted(maps.Keys(m.Meta)) {
		b = appendBytes(b, k)
		b = appendBytes(b, m.Meta[k])
	}
	return b
}

// appendBytes appends the length of s as a uvarint, then s.
func appendBytes(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// leaveAtRoom is the room GSP-130 keeps for a LeaveAt set after Join: its flag needs no byte,
// and the varint of a Unix millisecond time takes at most 10 bytes.
const leaveAtRoom = binary.MaxVarintLen64

// memberSize returns the size GSP-130 limits: the encoding of m without LeaveAt, plus the room
// for a LeaveAt set later.
func memberSize(m core.Member) int {
	m.LeaveAt = time.Time{}
	return len(encodeMember(m)) + leaveAtRoom
}

// checkSize returns an error wrapping ErrMemberTooLarge when memberSize(m) exceeds
// MaxMemberData.
func checkSize(m core.Member) error {
	if n := memberSize(m); n > MaxMemberData {
		return fmt.Errorf("%w: %d bytes including room for LeaveAt, limit %d", ErrMemberTooLarge, n, MaxMemberData)
	}
	return nil
}

// Decoding errors. decodeMember wraps them as "gossip: member data: <reason>".
var (
	errEmpty     = errors.New("empty")
	errVersion0  = errors.New("version 0")
	errTruncated = errors.New("truncated")
	errOverlong  = errors.New("varint overflows 64 bits")
	errPastEnd   = errors.New("length past the end")
	errKeyOrder  = errors.New("keys of Meta not strictly ascending")
)

// decodeMember decodes data into a member with the given ID and Slot -1.
func decodeMember(id string, data []byte) (core.Member, error) {
	m, err := decodeFields(data)
	if err != nil {
		return core.Member{}, fmt.Errorf("gossip: member data: %w", err)
	}
	m.ID = id
	m.Slot = -1
	return m, nil
}

// decodeFields decodes every field of data but ID and Slot.
func decodeFields(data []byte) (core.Member, error) {
	var m core.Member
	if len(data) == 0 {
		return m, errEmpty
	}
	if data[0] == 0 {
		return m, errVersion0
	}
	if len(data) < 2 {
		return m, errTruncated
	}
	flags := data[1]
	d := decoder{b: data[2:]}
	m.Draining = flags&flagDraining != 0
	addr, err := d.bytes()
	if err != nil {
		return m, err
	}
	m.Addr = addr
	if flags&flagJoinAt != 0 {
		ms, err := d.varint()
		if err != nil {
			return m, err
		}
		m.JoinAt = time.UnixMilli(ms).UTC()
	}
	if flags&flagLeaveAt != 0 {
		ms, err := d.varint()
		if err != nil {
			return m, err
		}
		m.LeaveAt = time.UnixMilli(ms).UTC()
	}
	n, err := d.uvarint()
	if err != nil {
		return m, err
	}
	if n == 0 {
		return m, nil
	}
	// Each entry takes at least two bytes, which bounds the size hint of a bad count.
	m.Meta = make(map[string]string, min(n, uint64(len(d.b)/2)))
	prev := ""
	for i := uint64(0); i < n; i++ {
		k, err := d.bytes()
		if err != nil {
			return m, err
		}
		if i > 0 && k <= prev {
			return m, errKeyOrder
		}
		v, err := d.bytes()
		if err != nil {
			return m, err
		}
		m.Meta[k] = v
		prev = k
	}
	return m, nil
}

// decoder reads the fields of member data from b, advancing it.
type decoder struct {
	b []byte
}

// uvarint reads an unsigned varint.
func (d *decoder) uvarint() (uint64, error) {
	v, n := binary.Uvarint(d.b)
	if err := varintErr(n); err != nil {
		return 0, err
	}
	d.b = d.b[n:]
	return v, nil
}

// varint reads a signed varint.
func (d *decoder) varint() (int64, error) {
	v, n := binary.Varint(d.b)
	if err := varintErr(n); err != nil {
		return 0, err
	}
	d.b = d.b[n:]
	return v, nil
}

// bytes reads a uvarint length and that many bytes.
func (d *decoder) bytes() (string, error) {
	n, err := d.uvarint()
	if err != nil {
		return "", err
	}
	if n > uint64(len(d.b)) {
		return "", errPastEnd
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s, nil
}

// varintErr maps the byte count of binary.Uvarint or binary.Varint to an error: 0 means the
// buffer ended inside the varint, a negative count that it overflows 64 bits.
func varintErr(n int) error {
	switch {
	case n == 0:
		return errTruncated
	case n < 0:
		return errOverlong
	}
	return nil
}
