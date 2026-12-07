// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"slices"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/core"
)

// Test hooks (GSP §11).

// EncodeMember returns the version-1 encoding of m.
func EncodeMember(m core.Member) []byte { return encodeMember(m) }

// DecodeMember decodes data as the member with the given ID.
func DecodeMember(id string, data []byte) (core.Member, error) { return decodeMember(id, data) }

// EffectiveConfig returns a copy of the memberlist configuration Members built for m.
func EffectiveConfig(m *Membership) *memberlist.Config {
	c := *m.conf
	return &c
}

// Intervals returns m's RetryInterval and RejoinInterval after defaults.
func Intervals(m *Membership) (retry, rejoin time.Duration) {
	return m.cfg.RetryInterval, m.cfg.RejoinInterval
}

// PropagationOf returns Propagation's estimate for n members under m's effective configuration.
func PropagationOf(m *Membership, n int) time.Duration { return propagation(m.conf, n) }

// Crash stops m's gossip the way a crash does: without the leave message, and without a last
// view or closing m's channels. m is then closed, so its Leave returns nil and does nothing.
func Crash(m *Membership) {
	m.mu.Lock()
	r := m.cur
	m.closed, m.cur = true, nil
	var list *memberlist.Memberlist
	if r != nil {
		list = r.list
	}
	m.mu.Unlock()
	if r == nil {
		return
	}
	r.halt()
	r.rejoins.Wait()
	if list != nil {
		_ = list.Shutdown()
	}
}

// Peers returns the names of the nodes m's memberlist counts as alive or suspect, or nil when m
// has not joined.
func Peers(m *Membership) []string {
	m.mu.Lock()
	var list *memberlist.Memberlist
	if m.cur != nil {
		list = m.cur.list
	}
	m.mu.Unlock()
	if list == nil {
		return nil
	}
	var names []string
	for _, n := range list.Members() {
		names = append(names, n.Name)
	}
	slices.Sort(names)
	return names
}

// SelfData returns the data m's memberlist holds and gossips for m's own node, and the encoding
// of m's own record, or nil and nil when m has not joined.
func SelfData(m *Membership) (gossiped, record []byte) {
	m.mu.Lock()
	r := m.cur
	if r == nil || !r.joined {
		m.mu.Unlock()
		return nil, nil
	}
	list, record := r.list, encodeMember(r.self)
	m.mu.Unlock()
	return list.LocalNode().Meta, record
}
