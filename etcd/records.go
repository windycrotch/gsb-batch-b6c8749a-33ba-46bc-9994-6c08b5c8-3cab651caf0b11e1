// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Shard records (ETC-200 to ETC-260).
//
// A shard record is two keys: the holder key, attached to the holder's session lease, and the
// term key, with no lease. A grant puts both with the value "<term> <holder>" in one transaction
// that compares both keys' mod revisions with those it read; a Release or a CloseSession puts
// the term key "<term>" and deletes the holder key. So the holder key exists only while its
// holder's lease does, and the term key keeps the term and the holder of the latest grant until
// a Release or a CloseSession clears it.
//
// Acquire decides on the holder key alone: present and naming another holder, the shard is held;
// otherwise it is granted. A record's Holder is the holder key's holder, else the term key's;
// its Term the larger of the two terms; its Version the larger of the two mod revisions. Every
// write of the Store to a record puts the term key, so every write takes a new Version, while
// lease expiry, which only deletes the holder key, changes neither the Holder nor the Version.
//
// etcd revokes an expired lease up to half a second after it expires, so an Acquire refused
// because of a holder key whose lease etcd reports with a TTL of 0 or less reads again every
// expiryPoll, for at most expiryWait (ETC-230).

var _ tenure.Store = (*Store)(nil)

// Limits of Acquire.
const (
	// maxAcquireTxns is how many failed grant transactions an Acquire makes (ETC-200).
	maxAcquireTxns = 3
	// expiryWait bounds how long an Acquire waits for an expired holder key to go (ETC-230).
	expiryWait = 2 * time.Second
	// expiryPoll is how long an Acquire waits before it reads an expired holder key again.
	expiryPoll = 100 * time.Millisecond
)

// shardRecord is a shard record as read: its holder key and its term key, each nil when absent.
type shardRecord struct {
	holderKV, termKV *mvccpb.KeyValue
}

// parsedRecord is a shard record with its values parsed (ETC-250).
type parsedRecord struct {
	// held is the holder key's holder, "" when the holder key is absent.
	held string
	// lease is the holder key's lease; clientv3.NoLease when it is absent or has none.
	lease clientv3.LeaseID
	// holder is the record's holder: held, else the term key's holder, else "".
	holder string
	// term is the larger of the two keys' terms, 0 when both are absent.
	term core.Term
	// holderRev and termRev are the keys' mod revisions, 0 when absent.
	holderRev, termRev int64
}

// parse parses the record's values; a value that does not parse fails with invalidValue.
func (r shardRecord) parse() (parsedRecord, error) {
	var p parsedRecord
	if kv := r.termKV; kv != nil {
		term, holder, err := parseTermValue(string(kv.Key), string(kv.Value))
		if err != nil {
			return parsedRecord{}, err
		}
		p.term, p.holder, p.termRev = term, holder, kv.ModRevision
	}
	if kv := r.holderKV; kv != nil {
		term, holder, err := parseHolderValue(string(kv.Key), string(kv.Value))
		if err != nil {
			return parsedRecord{}, err
		}
		p.held, p.holder, p.lease, p.holderRev = holder, holder, clientv3.LeaseID(kv.Lease), kv.ModRevision
		p.term = max(p.term, term)
	}
	return p, nil
}

// holding returns the record as a tenure.Holding of the shard; an absent record has only Space
// and Shard.
func (p parsedRecord) holding(space string, shard int) tenure.Holding {
	return tenure.Holding{
		Space:   space,
		Shard:   shard,
		Holder:  p.holder,
		Term:    p.term,
		Version: uint64(max(p.holderRev, p.termRev, 0)),
	}
}

// rangeKV returns the first key-value of the i-th response of the transaction resp, a range
// response, nil when there is none.
func rangeKV(resp *clientv3.TxnResponse, i int) *mvccpb.KeyValue {
	if i >= len(resp.Responses) {
		return nil
	}
	r := resp.Responses[i].GetResponseRange()
	if r == nil || len(r.Kvs) == 0 {
		return nil
	}
	return r.Kvs[0]
}

// checkRecordArgs checks the arguments of a method on a shard record, in parameter order.
func checkRecordArgs(method, holder, space string, shard int) error {
	if d := holderDetail(holder); d != "" {
		return argError(method, "holder", holder, d)
	}
	if d := spaceDetail(space); d != "" {
		return argError(method, "space", space, d)
	}
	if d := shardDetail(shard); d != "" {
		return argError(method, "shard", shard, d)
	}
	return nil
}

// retryPeriod returns the RetryPeriod of holder's latest Timing in this Store, or
// core.DefaultTiming's when it has none here.
func (s *Store) retryPeriod(holder string) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.sessions[holder]; st != nil && st.timing.RetryPeriod > 0 {
		return st.timing.RetryPeriod
	}
	return core.DefaultTiming.RetryPeriod
}

// sessionLease checks kv, holder's session key as the first read of Acquire, Confirm or
// ClaimSlot read it (ETC-200 (1)), against what the Store knows of the session, st, and returns
// the session's lease. A known session's key must exist with the session's lease; otherwise the
// lease is gone, and the holder ends. A holder the Store has no state for is adopted: the Store
// keeps the key's lease as the session's, with no Timing and no time of renewal, so only etcd
// decides when it ends; with no key, the holder ends.
func (s *Store) sessionLease(holder string, st session, known bool, kv *mvccpb.KeyValue) (clientv3.LeaseID, error) {
	if known {
		if kv == nil || clientv3.LeaseID(kv.Lease) != st.lease {
			s.end(holder)
			return clientv3.NoLease, lostError(holder, leaseNotFound(st.lease))
		}
		return st.lease, nil
	}
	if kv == nil || kv.Lease == int64(clientv3.NoLease) {
		s.end(holder)
		return clientv3.NoLease, lostError(holder, "no session key")
	}
	return s.adopt(holder, clientv3.LeaseID(kv.Lease))
}

// adopt keeps lease as the session of holder, a holder the Store had no state for when the
// call began. A session opened or ended here meanwhile wins: an ended one stays ended, and one
// of another lease ends.
func (s *Store) adopt(holder string, lease clientv3.LeaseID) (clientv3.LeaseID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.sessions[holder]
	switch {
	case st == nil:
		s.sessions[holder] = &session{lease: lease}
		return lease, nil
	case st.ended:
		return clientv3.NoLease, endedError(holder)
	case st.lease != lease:
		st.ended = true
		return clientv3.NoLease, lostError(holder, leaseNotFound(st.lease))
	}
	return lease, nil
}

// sleep waits for d, or until ctx is done, and returns ctx's error then.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Acquire grants the shard to holder with a new term when the record is absent, names no holder,
// names holder itself, or names a holder whose holder key is gone, as it is once that holder's
// session lease has expired or been revoked. Otherwise it returns a *tenure.HeldError with the
// RetryPeriod of holder's latest Timing in this Store (core.DefaultTiming's when it has none).
// It needs the live session of holder; otherwise it returns an error matching
// tenure.ErrSessionLost, and holder's session counts as ended in the Store from then on. A Store
// that did not open the session of holder uses the lease of holder's session key.
//
// It reads the record's two keys and holder's session key in one transaction, and grants in a
// transaction that fails when either key of the record changed since; it then decides again on
// what changed, at most three failed transactions in all. The grant puts both keys, the holder
// key with the lease of holder's session. When the holder key that refuses the grant has a lease
// that etcd reports as expiring within a second, or expired and not yet deleted, Acquire reads
// again every 100 ms for at most two seconds, then refuses. The new term is core.NextTerm of the
// record's term and the wall clock; a record at the largest term fails and writes nothing.
func (s *Store) Acquire(ctx context.Context, holder, space string, shard int) (core.Term, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.err != nil {
		return 0, s.err
	}
	if err := checkRecordArgs("Acquire", holder, space, shard); err != nil {
		return 0, err
	}
	hk, tk, sk := holderKey(s.prefix, space, shard), termKey(s.prefix, space, shard), sessionKey(s.prefix, holder)
	deadline := time.Now().Add(expiryWait)
	failed := 0
	for {
		// The local check runs again in every round, so a holder that waits never acts after
		// its own LeaseDuration.
		st, known, err := s.live(ctx, holder)
		if err != nil {
			return 0, err
		}
		read, err := s.kv().Txn(ctx).Then(clientv3.OpGet(hk), clientv3.OpGet(tk), clientv3.OpGet(sk)).Commit()
		if err != nil {
			return 0, fmt.Errorf("etcd: Acquire: %w", err)
		}
		lease, err := s.sessionLease(holder, st, known, rangeKV(read, 2))
		if err != nil {
			return 0, err
		}
		rec := shardRecord{holderKV: rangeKV(read, 0), termKV: rangeKV(read, 1)}

		var held parsedRecord
		for {
			p, err := rec.parse()
			if err != nil {
				return 0, err
			}
			if p.held != "" && p.held != holder {
				held = p
				break
			}
			if p.term == math.MaxUint64 {
				return 0, fmt.Errorf("etcd: acquire %s: term overflow", hk)
			}
			next := core.NextTerm(p.term, time.Now())
			v := recordValue(next, holder)
			commit, err := s.kv().Txn(ctx).If(
				clientv3.Compare(clientv3.ModRevision(hk), "=", p.holderRev),
				clientv3.Compare(clientv3.ModRevision(tk), "=", p.termRev),
			).Then(
				clientv3.OpPut(tk, v),
				clientv3.OpPut(hk, v, clientv3.WithLease(lease)),
			).Else(
				clientv3.OpGet(hk),
				clientv3.OpGet(tk),
			).Commit()
			if isLeaseNotFound(err) {
				s.end(holder)
				return 0, lostError(holder, leaseNotFound(lease))
			}
			if err != nil {
				return 0, fmt.Errorf("etcd: Acquire: %w", err)
			}
			if commit.Succeeded {
				return next, nil
			}
			if failed++; failed == maxAcquireTxns {
				return 0, fmt.Errorf("etcd: acquire %s: %d conflicting transactions", hk, maxAcquireTxns)
			}
			rec = shardRecord{holderKV: rangeKV(commit, 0), termKV: rangeKV(commit, 1)}
		}

		// Held (ETC-210), unless the holder key is about to go (ETC-230).
		refused := &tenure.HeldError{Holder: held.held, RetryAfter: s.retryPeriod(holder)}
		if held.lease == clientv3.NoLease || !time.Now().Add(expiryPoll).Before(deadline) {
			return 0, refused
		}
		ttl, err := s.lease().TimeToLive(ctx, held.lease)
		if err != nil && !isLeaseNotFound(err) {
			return 0, fmt.Errorf("etcd: Acquire: %w", err)
		}
		if err == nil && ttl.TTL > 0 {
			return 0, refused
		}
		if err := sleep(ctx, expiryPoll); err != nil {
			return 0, err
		}
	}
}

// Release clears the record's holder when the record names holder at term, keeping the term,
// with one transaction that compares the term key's value: it puts the term key with the term
// alone and deletes the holder key. Any other record, or none, is left as it is, and Release
// still returns nil. It does not look at the session of holder.
func (s *Store) Release(ctx context.Context, holder, space string, shard int, term core.Term) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if err := checkRecordArgs("Release", holder, space, shard); err != nil {
		return err
	}
	if d := termDetail(term); d != "" {
		return argError("Release", "term", term, d)
	}
	hk, tk := holderKey(s.prefix, space, shard), termKey(s.prefix, space, shard)
	_, err := s.kv().Txn(ctx).If(
		clientv3.Compare(clientv3.Value(tk), "=", recordValue(term, holder)),
	).Then(
		clientv3.OpPut(tk, clearedValue(term)),
		clientv3.OpDelete(hk),
	).Commit()
	if err != nil {
		return fmt.Errorf("etcd: Release: %w", err)
	}
	return nil
}

// Holdings returns every record of space, also those with no holder, sorted by shard, with one
// read. It does not look at sessions: a record whose holder's lease has ended still names that
// holder until a Release, a CloseSession or a grant changes it. Keys under the space that are
// not shard records are ignored, and a value that does not parse fails.
func (s *Store) Holdings(ctx context.Context, space string) ([]tenure.Holding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.err != nil {
		return nil, s.err
	}
	if d := spaceDetail(space); d != "" {
		return nil, argError("Holdings", "space", space, d)
	}
	resp, err := s.kv().Get(ctx, spacePrefix(s.prefix, space), clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd: Holdings: %w", err)
	}
	recs := map[int]*shardRecord{}
	var shards []int
	for _, kv := range resp.Kvs {
		k, ok := parseShardKey(s.prefix, string(kv.Key))
		if !ok || k.space != space {
			continue
		}
		r := recs[k.shard]
		if r == nil {
			r = &shardRecord{}
			recs[k.shard] = r
			shards = append(shards, k.shard)
		}
		if k.term {
			r.termKV = kv
		} else {
			r.holderKV = kv
		}
	}
	slices.Sort(shards)
	var out []tenure.Holding
	for _, shard := range shards {
		p, err := recs[shard].parse()
		if err != nil {
			return nil, err
		}
		out = append(out, p.holding(space, shard))
	}
	return out, nil
}

// Confirm returns the shard's record with one read, which shows every write committed before the
// call. A grant to another holder needs holder's holder key gone, so holder's lease had ended
// and no renewal of it can succeed afterwards: the read shows every grant that did not see a
// renewal of holder. Confirm writes nothing. It needs the live session of holder; otherwise it
// returns an error matching tenure.ErrSessionLost, and holder's session counts as ended in the
// Store from then on. term is not compared with the record, and an absent record reads as
// tenure.Holding{Space: space, Shard: shard}.
func (s *Store) Confirm(ctx context.Context, holder, space string, shard int, term core.Term) (tenure.Holding, error) {
	if err := ctx.Err(); err != nil {
		return tenure.Holding{}, err
	}
	if s.err != nil {
		return tenure.Holding{}, s.err
	}
	if err := checkRecordArgs("Confirm", holder, space, shard); err != nil {
		return tenure.Holding{}, err
	}
	if d := termDetail(term); d != "" {
		return tenure.Holding{}, argError("Confirm", "term", term, d)
	}
	st, known, err := s.live(ctx, holder)
	if err != nil {
		return tenure.Holding{}, err
	}
	hk, tk := holderKey(s.prefix, space, shard), termKey(s.prefix, space, shard)
	read, err := s.kv().Txn(ctx).Then(
		clientv3.OpGet(sessionKey(s.prefix, holder)),
		clientv3.OpGet(hk),
		clientv3.OpGet(tk),
	).Commit()
	if err != nil {
		return tenure.Holding{}, fmt.Errorf("etcd: Confirm: %w", err)
	}
	if _, err := s.sessionLease(holder, st, known, rangeKV(read, 0)); err != nil {
		return tenure.Holding{}, err
	}
	p, err := shardRecord{holderKV: rangeKV(read, 1), termKV: rangeKV(read, 2)}.parse()
	if err != nil {
		return tenure.Holding{}, err
	}
	return p.holding(space, shard), nil
}
