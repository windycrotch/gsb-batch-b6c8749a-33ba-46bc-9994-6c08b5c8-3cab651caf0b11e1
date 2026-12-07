// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// The member record (PGS-500). It is the Kubernetes adapter's member record (K8S-060), repeated
// here because adapters do not import each other: a tenure_members row holds it in its record
// column.

// memberRecordVersion is the only version of memberRecord.
const memberRecordVersion = 1

// memberRecord is the JSON of a member row's record. Fields that are zero are omitted, except v
// and id. Times are RFC 3339 in UTC with as many fractional digits as they need. The slot is not
// part of it: slots come from slot records.
type memberRecord struct {
	V        int               `json:"v"`
	ID       string            `json:"id"`
	Addr     string            `json:"addr,omitempty"`
	Meta     map[string]string `json:"meta,omitempty"`
	Draining bool              `json:"draining,omitempty"`
	JoinAt   string            `json:"joinAt,omitempty"`
	LeaveAt  string            `json:"leaveAt,omitempty"`
}

// encodeMember returns the record of m.
func encodeMember(m core.Member) string {
	r := memberRecord{
		V:        memberRecordVersion,
		ID:       m.ID,
		Addr:     m.Addr,
		Meta:     m.Meta,
		Draining: m.Draining,
		JoinAt:   encodeTime(m.JoinAt),
		LeaveAt:  encodeTime(m.LeaveAt),
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		// A memberRecord holds only strings, a map of strings, a bool and an int.
		panic(fmt.Sprintf("postgres: encode member record: %v", err))
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// decodeMember returns the member in s, the record of the member row of id, with Slot -1. It
// rejects invalid JSON, a version other than 1, an id other than id and a time that is not
// RFC 3339; it ignores unknown fields.
func decodeMember(id, s string) (core.Member, error) {
	var r memberRecord
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		return core.Member{}, fmt.Errorf("postgres: member record: %w", err)
	}
	if r.V != memberRecordVersion {
		return core.Member{}, fmt.Errorf("postgres: member record: version %d, want %d", r.V, memberRecordVersion)
	}
	if r.ID != id {
		return core.Member{}, fmt.Errorf("postgres: member record: id %q, want %q", r.ID, id)
	}
	m := core.Member{ID: r.ID, Addr: r.Addr, Meta: r.Meta, Draining: r.Draining, Slot: -1}
	var err error
	if m.JoinAt, err = decodeTime("joinAt", r.JoinAt); err != nil {
		return core.Member{}, err
	}
	if m.LeaveAt, err = decodeTime("leaveAt", r.LeaveAt); err != nil {
		return core.Member{}, err
	}
	return m, nil
}

// encodeTime returns t in RFC 3339 in UTC with nanoseconds, or "" for the zero time.
func encodeTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// decodeTime parses the time s of the member record field: the zero time for "", else an
// RFC 3339 time, returned in UTC.
func decodeTime(field, s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("postgres: member record: %s %q is not an RFC 3339 time", field, s)
	}
	return t.UTC(), nil
}
