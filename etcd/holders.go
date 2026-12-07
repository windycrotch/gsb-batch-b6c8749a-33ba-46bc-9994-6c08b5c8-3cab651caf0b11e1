// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

// Holder watches (ETC-400 to ETC-420).
//
// Both keys of every shard record sit under P/shard/, so one etcd watch of that prefix sees
// every change of every record in commit order. WatchHolders reads the prefix with a count-only
// read for the revision R, and watches it from R + 1: a write committed after WatchHolders
// returns has a revision above R, and one at or below R was committed before.
//
// The term key carries the record: every write of the Store to a record puts the term key with
// the record after the write (records.go), so the watch needs no previous values. A watch
// response's events are grouped by revision and record, records in key order (ETC-410):
//
//  1. a put of the term key sends the record in its value, with the revision as Version;
//  2. a deletion of the term key sends Holding{Space, Shard, Version: the revision};
//  3. events of the holder key alone send nothing: lease expiry and revocation delete it and
//     leave the record as it was, and a write from outside the Store is not a record write;
//  4. keys outside the layout, and term-key values that do not parse, are skipped and logged at
//     Warn once per key and revision.
//
// A send never blocks: a full buffer closes the channel instead. The channel is also closed,
// and the watch canceled, when ctx ends, when a watch response reports an error, a
// cancellation or a compaction, and when the watch channel closes (ETC-420), as the watch may
// then have missed a change.

var _ tenure.Watcher = (*Store)(nil)

// holderBuffer is the capacity of a WatchHolders channel.
const holderBuffer = 1024

// WatchHolders returns a channel that receives every write to a shard record of the Store's
// group, of any space, committed after WatchHolders returns, in commit order, each as the record
// after the write: a grant and a cleared holder as the record, and a deletion of the record as a
// Holding with only Space, Shard and Version set. Version is the etcd revision of the write. An
// expired or revoked lease changes no record and sends nothing, nor do Confirm, renewals and
// slot writes. The channel buffers 1024 values; it is closed when its buffer is full, when the
// etcd watch reports an error, a cancellation or a compaction or ends, and once ctx is done.
//
// WatchHolders reads the group's shard keys once, counting them only, for the revision to
// start from, and then keeps one etcd watch of them, which requires the cluster to have a
// leader, while the channel is open. Keys under the shard prefix that are not shard records,
// and values that do not parse, are skipped and logged at Warn.
func (s *Store) WatchHolders(ctx context.Context) (<-chan tenure.Holding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.err != nil {
		return nil, s.err
	}
	prefix := shardPrefix(s.prefix)
	read, err := s.kv().Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return nil, fmt.Errorf("etcd: WatchHolders: %w", err)
	}
	wctx, cancel := context.WithCancel(ctx)
	wch := s.watcher().Watch(clientv3.WithRequireLeader(wctx), prefix,
		clientv3.WithPrefix(), clientv3.WithRev(read.Header.Revision+1))
	ch := make(chan tenure.Holding, holderBuffer)
	go s.sendHolders(wctx, cancel, wch, ch)
	return ch, nil
}

// sendHolders sends the record changes of the watch wch to ch until one of ETC-420's ends,
// then cancels the watch and closes ch.
func (s *Store) sendHolders(ctx context.Context, cancel context.CancelFunc, wch clientv3.WatchChan, ch chan<- tenure.Holding) {
	defer close(ch)
	defer cancel()
	for {
		select {
		case <-ctx.Done():
			return
		case resp, ok := <-wch:
			if !ok || resp.Canceled || resp.CompactRevision != 0 || resp.Err() != nil {
				return
			}
			for _, h := range s.holdingsOf(resp.Events) {
				select {
				case ch <- h:
				default:
					return
				}
			}
		}
	}
}

// recordEvent is what one revision did to one shard record: its term key's event, nil when the
// revision did not touch the term key.
type recordEvent struct {
	space string
	shard int
	// key is the record's holder key, which orders the records of one revision.
	key  string
	term *clientv3.Event
}

// holdingsOf maps the events of one watch response, in revision order, to the values to send
// (ETC-410): per revision, one value per record whose term key the revision put or deleted,
// records in key order.
func (s *Store) holdingsOf(events []*clientv3.Event) []tenure.Holding {
	var out []tenure.Holding
	for i := 0; i < len(events); {
		rev := events[i].Kv.ModRevision
		j := i
		for j < len(events) && events[j].Kv.ModRevision == rev {
			j++
		}
		out = append(out, s.revisionHoldings(events[i:j], rev)...)
		i = j
	}
	return out
}

// revisionHoldings maps the events of the revision rev to the values to send.
func (s *Store) revisionHoldings(events []*clientv3.Event, rev int64) []tenure.Holding {
	var recs []recordEvent
	for _, ev := range events {
		key := string(ev.Kv.Key)
		k, ok := parseShardKey(s.prefix, key)
		if !ok {
			s.warnOnce(key, rev, "etcd: WatchHolders skips a key outside the key layout")
			continue
		}
		if !k.term {
			continue
		}
		recs = append(recs, recordEvent{space: k.space, shard: k.shard, key: holderKey(s.prefix, k.space, k.shard), term: ev})
	}
	slices.SortFunc(recs, func(a, b recordEvent) int { return strings.Compare(a.key, b.key) })
	var out []tenure.Holding
	for _, r := range recs {
		h := tenure.Holding{Space: r.space, Shard: r.shard, Version: uint64(max(rev, 0))}
		if r.term.Type == clientv3.EventTypePut {
			term, holder, err := parseTermValue(string(r.term.Kv.Key), string(r.term.Kv.Value))
			if err != nil {
				s.warnOnce(string(r.term.Kv.Key), rev, "etcd: WatchHolders skips a value that does not parse", "err", err)
				continue
			}
			h.Holder, h.Term = holder, term
		}
		out = append(out, h)
	}
	return out
}

// warnOnce logs msg at Warn for key at revision rev, unless the Store logged key at rev or a
// later revision already, as another WatchHolders channel of the Store may have.
func (s *Store) warnOnce(key string, rev int64, msg string, args ...any) {
	s.mu.Lock()
	if s.warned[key] >= rev {
		s.mu.Unlock()
		return
	}
	s.warned[key] = rev
	s.mu.Unlock()
	s.logger.Warn(msg, append([]any{"key", key, "revision", rev}, args...)...)
}
