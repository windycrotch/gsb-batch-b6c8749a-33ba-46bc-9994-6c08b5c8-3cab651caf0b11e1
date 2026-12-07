// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"fmt"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

// Slots (ETC-300 to ETC-330).
//
// The group's slot count is the key P/slots, with no lease, 0 when it is absent. Slot n is the
// key P/slot/<n>, naming its holder and attached to the holder's session lease, so it exists only
// while that lease does: a lease's expiry or revocation, by a new incarnation or by
// CloseSession, frees the holder's slots together with its shards. A claim is a transaction that
// fails when the count or any slot key changed since the claim read them; ReleaseSlot deletes a
// slot key that names the holder. Slot keys at or above the count stay with their holders.

var _ tenure.SlotStore = (*Store)(nil)

// maxClaimTxns is how many failed claim transactions a ClaimSlot makes (ETC-320).
const maxClaimTxns = 10

// noSlotError returns ClaimSlot's error when no slot below count is free (ETC-320).
func noSlotError(count int) error {
	return fmt.Errorf("etcd: no free slot among %d: %w", count, tenure.ErrNoSlot)
}

// retiredError returns ClaimSlot's error when holder holds slot, at or above count, and no slot
// below it (ETC-320).
func retiredError(holder string, slot, count int) error {
	return fmt.Errorf("etcd: %q holds slot %d, at or above the count %d: %w", holder, slot, count, tenure.ErrNoSlot)
}

// slotTable is the slot count and the slot keys as one read saw them.
type slotTable struct {
	// count is the slot count, 0 when P/slots is absent.
	count int
	// countRev is P/slots' mod revision, 0 when absent.
	countRev int64
	// slots holds each slot key's holder and lease, by slot.
	slots map[int]slotKV
}

// slotKV is one slot key as read.
type slotKV struct {
	holder string
	lease  clientv3.LeaseID
}

// parseSlots parses the count key's key-value countKV (nil when absent) and the key-values
// under P/slot/. Keys under P/slot/ that are not slot keys are ignored; a value that does not
// parse fails with invalidValue.
func (s *Store) parseSlots(countKV *mvccpb.KeyValue, kvs []*mvccpb.KeyValue) (slotTable, error) {
	t := slotTable{slots: map[int]slotKV{}}
	if countKV != nil {
		n, err := parseCountValue(string(countKV.Key), string(countKV.Value))
		if err != nil {
			return slotTable{}, err
		}
		t.count, t.countRev = n, countKV.ModRevision
	}
	for _, kv := range kvs {
		n, ok := parseSlotKey(s.prefix, string(kv.Key))
		if !ok {
			continue
		}
		h, err := parseSlotValue(string(kv.Key), string(kv.Value))
		if err != nil {
			return slotTable{}, err
		}
		t.slots[n] = slotKV{holder: h, lease: clientv3.LeaseID(kv.Lease)}
	}
	return t, nil
}

// rangeKVs returns the key-values of the i-th response of the transaction resp, a range
// response.
func rangeKVs(resp *clientv3.TxnResponse, i int) []*mvccpb.KeyValue {
	if i >= len(resp.Responses) {
		return nil
	}
	if r := resp.Responses[i].GetResponseRange(); r != nil {
		return r.Kvs
	}
	return nil
}

// SetSlots sets the group's slot count, 0 to 10000, with one put of a key with no lease. It
// changes no slot record, so the holder of a slot at or above the new count keeps it until the
// slot is released or the holder's session ends.
func (s *Store) SetSlots(ctx context.Context, count int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := countDetail(count); d != "" {
		return argError("SetSlots", "slot count", count, d)
	}
	if _, err := s.kv().Put(ctx, slotsKey(s.prefix), countValue(count)); err != nil {
		return fmt.Errorf("etcd: SetSlots: %w", err)
	}
	return nil
}

// ClaimSlot returns the lowest slot below the count that holder holds, without writing. When
// holder holds no slot below the count but one at or above it, or no slot below the count is
// free, it returns -1 and an error matching tenure.ErrNoSlot. Otherwise it claims the lowest free
// slot, one with no slot key: a slot key exists only while its holder's session lease does. It
// needs the live session of holder; otherwise it returns -1 and an error matching
// tenure.ErrSessionLost, and holder's session counts as ended in the Store from then on. A Store
// that did not open the session of holder uses the lease of holder's session key.
//
// It reads the count, the slot keys and holder's session key in one transaction, and claims in
// a transaction that fails when the count or any slot key changed since; it then reads again, at
// most ten failed transactions in all. The claimed slot key has the lease of holder's session.
// When every slot below the count is held and one of their leases is one that etcd reports as
// expiring within a second, or expired and not yet deleted, ClaimSlot reads again every 100 ms
// for at most two seconds before it gives up.
func (s *Store) ClaimSlot(ctx context.Context, holder string) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if s.err != nil {
		return -1, s.err
	}
	if d := holderDetail(holder); d != "" {
		return -1, argError("ClaimSlot", "holder", holder, d)
	}
	ck, prefix, sk := slotsKey(s.prefix), slotPrefix(s.prefix), sessionKey(s.prefix, holder)
	deadline := time.Now().Add(expiryWait)
	failed := 0
	for {
		st, known, err := s.live(ctx, holder)
		if err != nil {
			return -1, err
		}
		read, err := s.kv().Txn(ctx).Then(
			clientv3.OpGet(ck),
			clientv3.OpGet(prefix, clientv3.WithPrefix()),
			clientv3.OpGet(sk),
		).Commit()
		if err != nil {
			return -1, fmt.Errorf("etcd: ClaimSlot: %w", err)
		}
		lease, err := s.sessionLease(holder, st, known, rangeKV(read, 2))
		if err != nil {
			return -1, err
		}
		t, err := s.parseSlots(rangeKV(read, 0), rangeKVs(read, 1))
		if err != nil {
			return -1, err
		}

		// The holder's own slot: the lowest below the count, else the lowest retired one.
		own, retired := -1, -1
		for n, k := range t.slots {
			switch {
			case k.holder != holder:
			case n < t.count && (own < 0 || n < own):
				own = n
			case n >= t.count && (retired < 0 || n < retired):
				retired = n
			}
		}
		if own >= 0 {
			return own, nil
		}
		if retired >= 0 {
			return -1, retiredError(holder, retired, t.count)
		}

		free := -1
		for n := range t.count {
			if _, ok := t.slots[n]; !ok {
				free = n
				break
			}
		}
		if free >= 0 {
			commit, err := s.kv().Txn(ctx).If(
				clientv3.Compare(clientv3.ModRevision(ck), "=", t.countRev),
				clientv3.Compare(clientv3.ModRevision(prefix), "<", read.Header.Revision+1).WithPrefix(),
			).Then(
				clientv3.OpPut(slotKey(s.prefix, free), slotValue(holder), clientv3.WithLease(lease)),
			).Commit()
			if isLeaseNotFound(err) {
				s.end(holder)
				return -1, lostError(holder, leaseNotFound(lease))
			}
			if err != nil {
				return -1, fmt.Errorf("etcd: ClaimSlot: %w", err)
			}
			if commit.Succeeded {
				return free, nil
			}
			if failed++; failed == maxClaimTxns {
				return -1, fmt.Errorf("etcd: ClaimSlot: %d conflicting transactions", maxClaimTxns)
			}
			continue
		}

		// No free slot (ETC-230's wait over the slot holders' leases).
		if !time.Now().Add(expiryPoll).Before(deadline) {
			return -1, noSlotError(t.count)
		}
		ending, err := s.endingLease(ctx, t)
		if err != nil {
			return -1, err
		}
		if !ending {
			return -1, noSlotError(t.count)
		}
		if err := sleep(ctx, expiryPoll); err != nil {
			return -1, err
		}
	}
}

// endingLease reports whether etcd reports the lease of a slot key below the count with a TTL of
// 0 or less, asking about each lease once, in slot order, until one does.
func (s *Store) endingLease(ctx context.Context, t slotTable) (bool, error) {
	asked := map[clientv3.LeaseID]bool{}
	for n := range t.count {
		lease := t.slots[n].lease
		if lease == clientv3.NoLease || asked[lease] {
			continue
		}
		asked[lease] = true
		resp, err := s.lease().TimeToLive(ctx, lease)
		if isLeaseNotFound(err) || err == nil && resp.TTL <= 0 {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("etcd: ClaimSlot: %w", err)
		}
	}
	return false, nil
}

// ReleaseSlot clears the slot's holder when the slot key names holder, with one transaction that
// compares its value and deletes it. Any other slot key, or none, is left as it is, and
// ReleaseSlot still returns nil. It does not look at the session of holder.
func (s *Store) ReleaseSlot(ctx context.Context, holder string, slot int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("ReleaseSlot", "holder", holder, d)
	}
	if d := slotDetail(slot); d != "" {
		return argError("ReleaseSlot", "slot", slot, d)
	}
	key := slotKey(s.prefix, slot)
	_, err := s.kv().Txn(ctx).If(
		clientv3.Compare(clientv3.Value(key), "=", slotValue(holder)),
	).Then(
		clientv3.OpDelete(key),
	).Commit()
	if err != nil {
		return fmt.Errorf("etcd: ReleaseSlot: %w", err)
	}
	return nil
}

// Slots returns the slot count and one entry per slot below it: the holder its slot key names,
// else "". A slot key exists only while its holder's session lease does. When the count is 0 it
// returns 0, nil, nil. It reads with one transaction; a value that does not parse fails.
func (s *Store) Slots(ctx context.Context) (count int, holders []string, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if s.err != nil {
		return 0, nil, s.err
	}
	read, err := s.kv().Txn(ctx).Then(
		clientv3.OpGet(slotsKey(s.prefix)),
		clientv3.OpGet(slotPrefix(s.prefix), clientv3.WithPrefix()),
	).Commit()
	if err != nil {
		return 0, nil, fmt.Errorf("etcd: Slots: %w", err)
	}
	t, err := s.parseSlots(rangeKV(read, 0), rangeKVs(read, 1))
	if err != nil {
		return 0, nil, err
	}
	if t.count == 0 {
		return 0, nil, nil
	}
	holders = make([]string, t.count)
	for n, k := range t.slots {
		if n < t.count {
			holders[n] = k.holder
		}
	}
	return t.count, holders, nil
}
