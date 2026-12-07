// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Sessions (ETC-100 to ETC-140).
//
// A session is one etcd lease of leaseTTL(LeaseDuration) seconds, which etcd may raise to its
// minimum, with the key P/session/<holder> attached; the holder's holder keys and slot keys are
// attached to it too, so revoking or expiring the lease deletes them all. The Store keeps, per
// holder, what it knows of the holder's session: the lease, the TTL etcd granted, the Timing of
// the latest successful KeepAlive, sent (the Store's monotonic time just before it sent the
// latest successful grant or renewal, zero when unknown) and ended. An ended holder stays ended
// for the Store's life, and every call that needs its session then fails with endedError and no
// request.
//
// The local check (ETC-120, live) runs first in every call that needs a session: once
// LeaseDuration of the latest Timing has passed since sent, the session is lost here, whatever
// etcd says, so the holder never acts in the gap between its lease's expiry and the leader's
// revocation of it.

// Limits of the session transactions.
const (
	// maxOpenRounds is how many rounds of reads and commits an open makes (ETC-110).
	maxOpenRounds = 3
	// maxCloseTxns is how many failed clearing transactions CloseSession makes (ETC-140).
	maxCloseTxns = 3
	// maxClearsPerTxn is how many records one clearing transaction clears. Each takes two
	// comparisons and two operations, and etcd refuses a transaction of more than 128
	// operations by default (its --max-txn-ops).
	maxClearsPerTxn = 64
)

// revokeTimeout bounds a best-effort revocation, which runs also when the call's ctx is done.
const revokeTimeout = 5 * time.Second

// session is what the Store knows of one holder's session. The Store's mu guards it.
type session struct {
	// lease is the session's etcd lease.
	lease clientv3.LeaseID
	// ttl is the TTL etcd granted the lease, in seconds; 0 when unknown.
	ttl int64
	// timing is the Timing of the latest successful KeepAlive; zero when there was none.
	timing core.Timing
	// sent is the Store's monotonic time just before it sent the latest successful grant or
	// renewal of the lease; zero when unknown.
	sent time.Time
	// ended is set once the session has ended here; it stays set.
	ended bool
}

// leaseTTL returns the TTL of a lease for d: max(1, ⌈d / 1s⌉) seconds (ETC-100).
func leaseTTL(d time.Duration) int64 {
	ttl := int64(d / time.Second)
	if time.Duration(ttl)*time.Second < d {
		ttl++
	}
	return max(1, ttl)
}

// lostError returns the error of a session found lost (ETC-120).
func lostError(holder, reason string) error {
	return fmt.Errorf("etcd: session %q lost: %s: %w", holder, reason, tenure.ErrSessionLost)
}

// endedError returns the error of a call that needs the session of a holder the Store knows has
// ended; no request is sent (ETC-100).
func endedError(holder string) error {
	return fmt.Errorf("etcd: session %q ended: %w", holder, tenure.ErrSessionLost)
}

// leaseNotFound returns the reason of a session whose lease etcd does not have.
func leaseNotFound(lease clientv3.LeaseID) string {
	return fmt.Sprintf("lease %016x not found", int64(lease))
}

// isLeaseNotFound reports whether err is etcd's error for a lease it does not have.
func isLeaseNotFound(err error) bool {
	return errors.Is(err, rpctypes.ErrLeaseNotFound)
}

// ttlError returns KeepAlive's refusal of a Timing that needs a longer lease than the session's
// (ETC-120).
func ttlError(holder string, d time.Duration, need, have int64) error {
	return fmt.Errorf("etcd: KeepAlive: LeaseDuration %v needs a lease of %v, and the session of %q has %v",
		d, time.Duration(need)*time.Second, holder, time.Duration(have)*time.Second)
}

// live is the local check of every call that needs the session of holder (ETC-120). It returns
// a copy of what the Store knows of the session and whether the Store knows anything; for an
// ended holder, endedError. For a holder whose LeaseDuration has passed since sent, it ends the
// holder, revokes the lease (best effort) and returns lostError. It sends no request but that
// revocation.
func (s *Store) live(ctx context.Context, holder string) (session, bool, error) {
	s.mu.Lock()
	st := s.sessions[holder]
	switch {
	case st == nil:
		s.mu.Unlock()
		return session{}, false, nil
	case st.ended:
		s.mu.Unlock()
		return session{}, true, endedError(holder)
	case !st.sent.IsZero() && s.now().Sub(st.sent) >= st.timing.LeaseDuration:
		st.ended = true
		lease, d := st.lease, st.timing.LeaseDuration
		s.mu.Unlock()
		s.revoke(ctx, holder, lease)
		return session{}, true, lostError(holder, fmt.Sprintf("not renewed for %v", d))
	}
	cp := *st
	s.mu.Unlock()
	return cp, true, nil
}

// end marks holder's session as ended here, for the Store's life, and returns its lease, 0 when
// the Store knew none.
func (s *Store) end(holder string) clientv3.LeaseID {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.sessions[holder]
	if st == nil {
		s.sessions[holder] = &session{ended: true}
		return 0
	}
	st.ended = true
	return st.lease
}

// revoke revokes lease, best effort: a lease etcd does not have is revoked already, and any other
// failure is logged at Warn. It runs also when ctx is done, for at most revokeTimeout.
func (s *Store) revoke(ctx context.Context, holder string, lease clientv3.LeaseID) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), revokeTimeout)
	defer cancel()
	if _, err := s.lease().Revoke(ctx, lease); err != nil && !isLeaseNotFound(err) {
		s.logger.Warn("etcd: revoking a session's lease failed",
			"prefix", s.prefix, "holder", holder, "lease", fmt.Sprintf("%016x", int64(lease)), "err", err)
	}
}

// KeepAlive opens a session for holder, or renews the session it has.
//
// Opening reads the session keys of holder's member ID. When another Store opened holder's own
// session, KeepAlive adopts its lease and renews it. Otherwise it revokes the lease of every
// other session of the member ID, which deletes their keys, grants a lease of timing's
// LeaseDuration rounded up to a whole second (at least one second), and attaches holder's session
// key to it in a transaction that fails when a session of the member ID appeared meanwhile; it
// then starts over, at most three times in all, and grants no second lease. A failed open revokes
// the lease it granted.
//
// A renewal sends one keep-alive request for the session's lease. A Timing whose LeaseDuration
// needs a longer lease than the session has is refused without a request; a shorter one is
// fine, as the lease outlives it.
//
// KeepAlive fails with an error matching tenure.ErrSessionLost when etcd no longer has the
// session's lease, also when another session of the member ID or CloseSession revoked it, and
// when LeaseDuration of the latest Timing has passed since the latest successful renewal was
// sent: then it revokes the lease. From then on every call that needs that session fails at
// once.
func (s *Store) KeepAlive(ctx context.Context, holder string, timing core.Timing) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("KeepAlive", "holder", holder, d)
	}
	if err := timing.Validate(); err != nil {
		return fmt.Errorf("etcd: KeepAlive: %w", err)
	}
	st, known, err := s.live(ctx, holder)
	if err != nil {
		return err
	}
	if !known {
		return s.open(ctx, holder, timing)
	}
	return s.renew(ctx, holder, st, timing)
}

// renew renews the session st of holder with one keep-alive request (ETC-120).
func (s *Store) renew(ctx context.Context, holder string, st session, timing core.Timing) error {
	need := leaseTTL(timing.LeaseDuration)
	if st.ttl > 0 && need > st.ttl {
		return ttlError(holder, timing.LeaseDuration, need, st.ttl)
	}
	sent := s.now()
	resp, err := s.lease().KeepAliveOnce(ctx, st.lease)
	if isLeaseNotFound(err) {
		s.end(holder)
		return lostError(holder, leaseNotFound(st.lease))
	}
	if err != nil {
		return fmt.Errorf("etcd: KeepAlive: %w", err)
	}
	return s.renewed(holder, st.lease, resp.TTL, timing, sent)
}

// renewed records a successful renewal of lease, sent at sent, whose response gave ttl. It
// refuses timing, keeping the session's latest Timing, when it needs a longer lease.
func (s *Store) renewed(holder string, lease clientv3.LeaseID, ttl int64, timing core.Timing, sent time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.sessions[holder]
	if st == nil || st.lease != lease || st.ended {
		// Only CloseSession or a lost session changes a known holder's state, and both end it.
		return endedError(holder)
	}
	st.ttl = ttl
	if need := leaseTTL(timing.LeaseDuration); need > ttl {
		return ttlError(holder, timing.LeaseDuration, need, ttl)
	}
	st.timing = timing
	if sent.After(st.sent) {
		st.sent = sent
	}
	return nil
}

// open opens the session of holder (ETC-110): up to maxOpenRounds rounds of one read of the
// member's session keys, then an adoption of holder's own key, or the revocation of the other
// keys' leases, a grant (once per call) and a commit that fails when a session key of the
// member exists.
func (s *Store) open(ctx context.Context, holder string, timing core.Timing) error {
	member := memberOf(holder)
	own := sessionKey(s.prefix, holder)
	bare, incarnations := sessionKey(s.prefix, member), incarnationPrefix(s.prefix, member)
	var (
		granted    clientv3.LeaseID
		grantedTTL int64
		grantSent  time.Time
	)
	// abandon revokes the granted lease, if any, and returns err.
	abandon := func(err error) error {
		if granted != 0 {
			s.revoke(ctx, holder, granted)
		}
		return err
	}
	for range maxOpenRounds {
		read, err := s.kv().Txn(ctx).Then(
			clientv3.OpGet(bare),
			clientv3.OpGet(incarnations, clientv3.WithPrefix()),
		).Commit()
		if err != nil {
			return abandon(fmt.Errorf("etcd: KeepAlive: %w", err))
		}
		var (
			ownKey *mvccpb.KeyValue
			others []clientv3.LeaseID
		)
		for _, r := range read.Responses {
			for _, kv := range r.GetResponseRange().Kvs {
				lease := clientv3.LeaseID(kv.Lease)
				switch {
				case string(kv.Key) == own:
					ownKey = kv
				case lease != clientv3.NoLease && !slices.Contains(others, lease):
					others = append(others, lease)
				}
			}
		}

		if ownKey != nil {
			// Another Store opened holder's session: adopt its lease.
			lease := clientv3.LeaseID(ownKey.Lease)
			sent := s.now()
			resp, err := s.lease().KeepAliveOnce(ctx, lease)
			if isLeaseNotFound(err) {
				continue // it expired meanwhile, and its key with it
			}
			if err != nil {
				return abandon(fmt.Errorf("etcd: KeepAlive: %w", err))
			}
			if granted != 0 && granted != lease {
				s.revoke(ctx, holder, granted)
			}
			return s.opened(ctx, holder, lease, resp.TTL, timing, sent)
		}

		for _, lease := range others {
			if _, err := s.lease().Revoke(ctx, lease); err != nil && !isLeaseNotFound(err) {
				return abandon(fmt.Errorf("etcd: KeepAlive: %w", err))
			}
		}

		if granted == 0 {
			grantSent = s.now()
			resp, err := s.lease().Grant(ctx, leaseTTL(timing.LeaseDuration))
			if err != nil {
				return fmt.Errorf("etcd: KeepAlive: %w", err)
			}
			granted, grantedTTL = resp.ID, resp.TTL
		}

		commit, err := s.kv().Txn(ctx).If(
			clientv3.Compare(clientv3.CreateRevision(bare), "=", 0),
			clientv3.Compare(clientv3.CreateRevision(incarnations), "=", 0).WithPrefix(),
		).Then(
			clientv3.OpPut(own, sessionValue, clientv3.WithLease(granted)),
		).Commit()
		if err != nil {
			return abandon(fmt.Errorf("etcd: KeepAlive: %w", err))
		}
		if commit.Succeeded {
			return s.opened(ctx, holder, granted, grantedTTL, timing, grantSent)
		}
	}
	return abandon(fmt.Errorf("etcd: KeepAlive: session %q: %d conflicting transactions", holder, maxOpenRounds))
}

// opened records the session of holder that an open granted or adopted: lease, of TTL ttl,
// granted or renewed by a request sent at sent. An adopted lease shorter than timing needs is
// refused, and the Store keeps no state for holder. A holder closed meanwhile stays ended, and
// its lease is revoked.
func (s *Store) opened(ctx context.Context, holder string, lease clientv3.LeaseID, ttl int64, timing core.Timing, sent time.Time) error {
	if need := leaseTTL(timing.LeaseDuration); need > ttl {
		return ttlError(holder, timing.LeaseDuration, need, ttl)
	}
	s.mu.Lock()
	if st := s.sessions[holder]; st != nil && st.ended {
		s.mu.Unlock()
		s.revoke(ctx, holder, lease)
		return endedError(holder)
	}
	s.sessions[holder] = &session{lease: lease, ttl: ttl, timing: timing, sent: sent}
	s.mu.Unlock()
	return nil
}

// CloseSession ends the session of holder for good in this Store, also for a holder that is
// unknown or already ended. It revokes the lease of holder's session key, and the lease the Store
// knows for holder, which deletes the session key and the shard and slot keys attached to the
// lease. Then it clears holder from every shard record that still names it, keeping the terms,
// in transactions that fail when a record changed since it was read; it then reads again, at
// most three failed transactions in all. Records other holders took are untouched. CloseSession
// never returns an error matching tenure.ErrSessionLost. A Store that never saw holder can still
// open a session for it, so a closed holder must not be used again.
func (s *Store) CloseSession(ctx context.Context, holder string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("CloseSession", "holder", holder, d)
	}
	// The holder must not renew from here on, whatever the outcome.
	known := s.end(holder)
	resp, err := s.kv().Get(ctx, sessionKey(s.prefix, holder))
	if err != nil {
		return fmt.Errorf("etcd: CloseSession: %w", err)
	}
	var leases []clientv3.LeaseID
	for _, kv := range resp.Kvs {
		if kv.Lease != int64(clientv3.NoLease) {
			leases = append(leases, clientv3.LeaseID(kv.Lease))
		}
	}
	if known != clientv3.NoLease && !slices.Contains(leases, known) {
		leases = append(leases, known)
	}
	for _, lease := range leases {
		if _, err := s.lease().Revoke(ctx, lease); err != nil && !isLeaseNotFound(err) {
			return fmt.Errorf("etcd: CloseSession: %w", err)
		}
	}
	return s.clearRecords(ctx, holder)
}

// clearing is a shard record that names a closed holder, to be cleared (ETC-140).
type clearing struct {
	holderKey, termKey string
	holderRev, termRev int64 // the keys' mod revisions, 0 when absent
	term               core.Term
	named, otherHeld   bool
}

// clearRecords clears holder from every shard record that names it (ETC-140): one prefix read of
// P/shard/, then transactions of at most maxClearsPerTxn records, each comparing both keys' mod
// revisions of every record it clears, putting the term key "<term>" and deleting the holder key.
// A failed transaction reads again, at most maxCloseTxns failed transactions in all.
func (s *Store) clearRecords(ctx context.Context, holder string) error {
	for range maxCloseTxns {
		resp, err := s.kv().Get(ctx, shardPrefix(s.prefix), clientv3.WithPrefix())
		if err != nil {
			return fmt.Errorf("etcd: CloseSession: %w", err)
		}
		recs := s.namingRecords(resp.Kvs, holder)
		failed := false
		for chunk := range slices.Chunk(recs, maxClearsPerTxn) {
			cmps := make([]clientv3.Cmp, 0, 2*len(chunk))
			ops := make([]clientv3.Op, 0, 2*len(chunk))
			for _, r := range chunk {
				cmps = append(cmps,
					clientv3.Compare(clientv3.ModRevision(r.holderKey), "=", r.holderRev),
					clientv3.Compare(clientv3.ModRevision(r.termKey), "=", r.termRev))
				ops = append(ops, clientv3.OpPut(r.termKey, clearedValue(r.term)), clientv3.OpDelete(r.holderKey))
			}
			commit, err := s.kv().Txn(ctx).If(cmps...).Then(ops...).Commit()
			if err != nil {
				return fmt.Errorf("etcd: CloseSession: %w", err)
			}
			if !commit.Succeeded {
				failed = true
				break
			}
		}
		if !failed {
			return nil
		}
	}
	return fmt.Errorf("etcd: CloseSession: %q: %d conflicting transactions", holder, maxCloseTxns)
}

// namingRecords returns, in key order, the shard records among kvs, the keys under P/shard/,
// that name holder in their holder key or their term key and whose holder key names no other
// holder. Keys of neither shard form are ignored; a record with a malformed value is skipped and
// logged at Warn.
func (s *Store) namingRecords(kvs []*mvccpb.KeyValue, holder string) []clearing {
	type id struct {
		space string
		shard int
	}
	var order []id
	recs := map[id]*clearing{}
	bad := map[id]bool{}
	for _, kv := range kvs {
		key, v := string(kv.Key), string(kv.Value)
		k, ok := parseShardKey(s.prefix, key)
		if !ok {
			continue
		}
		rid := id{k.space, k.shard}
		r := recs[rid]
		if r == nil {
			r = &clearing{holderKey: holderKey(s.prefix, k.space, k.shard), termKey: termKey(s.prefix, k.space, k.shard)}
			recs[rid] = r
			order = append(order, rid)
		}
		var (
			term core.Term
			name string
			err  error
		)
		if k.term {
			term, name, err = parseTermValue(key, v)
			r.termRev = kv.ModRevision
		} else {
			term, name, err = parseHolderValue(key, v)
			r.holderRev = kv.ModRevision
			r.otherHeld = err == nil && name != holder
		}
		if err != nil {
			s.logger.Warn("etcd: CloseSession skips a shard record", "holder", holder, "err", err)
			bad[rid] = true
			continue
		}
		r.term = max(r.term, term)
		r.named = r.named || name == holder
	}
	var out []clearing
	for _, rid := range order {
		if r := recs[rid]; !bad[rid] && r.named && !r.otherHeld {
			out = append(out, *r)
		}
	}
	return out
}
