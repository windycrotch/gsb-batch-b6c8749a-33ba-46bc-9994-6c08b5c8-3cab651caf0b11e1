// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/metadata"

	"github.com/hmdsefi/tenure"
)

// watchWait bounds how long a test waits for a watch channel to send, to close or to end its
// watch.
const watchWait = 10 * time.Second

// watchHolders calls WatchHolders and fails the test unless it returns a channel and nil.
func watchHolders(t testing.TB, s *Store, ctx context.Context) <-chan tenure.Holding {
	t.Helper()
	ch, err := s.WatchHolders(ctx)
	if err != nil || ch == nil {
		t.Fatalf("WatchHolders() = %v, %v, want a channel, nil", ch, err)
	}
	return ch
}

// nextHolding fails the test unless the next value ch sends, within watchWait, is want.
func nextHolding(t testing.TB, step string, ch <-chan tenure.Holding, want tenure.Holding) {
	t.Helper()
	select {
	case got, ok := <-ch:
		if !ok {
			t.Fatalf("%s: the channel closed, want %+v", step, want)
		}
		if got != want {
			t.Fatalf("%s: the channel sent %+v, want %+v", step, got, want)
		}
	case <-time.After(watchWait):
		t.Fatalf("%s: the channel sent nothing for %v, want %+v", step, watchWait, want)
	}
}

// wantQuiet fails the test if ch sends a value or closes within d.
func wantQuiet(t testing.TB, step string, ch <-chan tenure.Holding, d time.Duration) {
	t.Helper()
	select {
	case got, ok := <-ch:
		t.Fatalf("%s: the channel sent %+v (open %v), want nothing", step, got, ok)
	case <-time.After(d):
	}
}

// wantClosed fails the test unless ch is closed and sends no value first, within watchWait.
func wantClosed(t testing.TB, step string, ch <-chan tenure.Holding) {
	t.Helper()
	select {
	case got, ok := <-ch:
		if ok {
			t.Fatalf("%s: the channel sent %+v, want it closed with no value", step, got)
		}
	case <-time.After(watchWait):
		t.Fatalf("%s: the channel is still open after %v, want it closed", step, watchWait)
	}
}

// wantDone fails the test unless ctx, a watch's context, is done within watchWait: the Store has
// canceled the watch.
func wantDone(t testing.TB, step string, ctx context.Context) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(watchWait):
		t.Fatalf("%s: the watch is not canceled after %v", step, watchWait)
	}
}

// keepWatch makes rec's next watches go to the inner Watcher and sends each one's context on the
// returned channel, so a test can tell when the Store has canceled the watch.
func keepWatch(rec *recorder) <-chan context.Context {
	ctxs := make(chan context.Context, 8)
	rec.watchWith(func(inner clientv3.Watcher, ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
		ctxs <- ctx
		return inner.Watch(ctx, key, opts...)
	})
	return ctxs
}

// revision returns the server's current revision, through the raw client.
func (e *testEtcd) revision(t testing.TB) int64 {
	t.Helper()
	resp, err := e.raw.Get(t.Context(), e.prefix+"/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return resp.Header.Revision
}

// rawTxn commits a transaction of ops through the raw client and returns its revision.
func (e *testEtcd) rawTxn(t testing.TB, ops ...clientv3.Op) int64 {
	t.Helper()
	resp, err := e.raw.Txn(t.Context()).Then(ops...).Commit()
	if err != nil {
		t.Fatal(err)
	}
	return resp.Header.Revision
}

// logRecorder is a slog.Handler that keeps the records it handles.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (h *logRecorder) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *logRecorder) WithGroup(string) slog.Handler            { return h }

func (h *logRecorder) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

// warnings returns the messages of the Warn records, each followed by its key attribute, if any,
// and its err attribute, if any, as "<msg> <key>: <err>".
func (h *logRecorder) warnings() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, r := range h.records {
		if r.Level != slog.LevelWarn {
			continue
		}
		msg := r.Message
		var errText string
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "key":
				msg += " " + a.Value.String()
			case "err":
				errText = ": " + a.Value.String()
			}
			return true
		})
		out = append(out, msg+errText)
	}
	return out
}

// TestATETC16WatchHolders checks ETC-400 and ETC-410 on a server. WatchHolders sends a
// count-only read of P/shard/ and one prefix watch of it from the read's revision + 1. Two
// channels of one Store, the second opened right after the first, receive exactly six values,
// with increasing revisions: a grant through the Store, a grant through another Store on another
// client, a Release, a raw put of a term key (a record write: the term key carries the record),
// a grant of a shard whose holder's lease was revoked, and a raw deletion of a record, each the
// record after the write with its revision as Version. Nothing is sent for renewals, Confirm,
// slot writes, a raw holder-key put, a lease revocation, a lease expiry, keys under P/shard/
// outside the layout or a term key whose value does not parse; the last two are logged at Warn
// once per key and revision, though two channels see them. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATETC16WatchHolders(t *testing.T) {
	e := newEtcd(t)
	if _, err := NewStore(nil, "/p").WatchHolders(t.Context()); errText(err) != "etcd: nil client" {
		t.Errorf("WatchHolders of a Store with no client = %s, want etcd: nil client", errText(err))
	}
	ctx := t.Context()
	logs := &logRecorder{}
	c, rec := e.client(t)
	s := NewStore(c, e.prefix, WithLogger(slog.New(logs)))
	cp, _ := e.client(t)
	p := NewStore(cp, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, p, "b/1", T)

	rec.reset()
	var ops []clientv3.Op
	rec.watchWith(func(inner clientv3.Watcher, wctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
		ops = append(ops, clientv3.OpGet(key, opts...))
		return inner.Watch(wctx, key, opts...)
	})
	before := e.revision(t)
	ch1 := watchHolders(t, s, ctx)
	ch2 := watchHolders(t, s, ctx)
	after := e.revision(t)
	rec.watchWith(nil)
	wantRequests(t, "WatchHolders", rec, "KV.Get", "Watcher.Watch", "KV.Get", "Watcher.Watch")
	prefix := shardPrefix(e.prefix)
	for _, r := range rec.requests() {
		if r.key != prefix {
			t.Errorf("WatchHolders sent %s of %q, want %q", r.name, r.key, prefix)
		}
	}
	for _, op := range ops {
		if op.Rev() <= before || op.Rev() > after+1 || string(op.RangeBytes()) != clientv3.GetPrefixRangeEnd(prefix) {
			t.Errorf("WatchHolders watched from revision %d to the key %q, want from a revision in (%d, %d] to the end of the prefix",
				op.Rev(), op.RangeBytes(), before, after+1)
		}
	}

	next := func(step string, want tenure.Holding) {
		t.Helper()
		nextHolding(t, step+" (first channel)", ch1, want)
		nextHolding(t, step+" (second channel)", ch2, want)
	}
	var top uint64
	sent := func(step string, want tenure.Holding) {
		t.Helper()
		if want.Version <= top {
			t.Fatalf("%s: version %d, want above %d", step, want.Version, top)
		}
		top = want.Version
		next(step, want)
	}

	// 1: a grant through the Store.
	t1 := acquire(t, s, "a/1", "x", 0)
	sent("grant", e.holding(t, "x", 0))

	// Renewals, Confirm, slot writes, a raw holder-key put, keys outside the layout and a
	// malformed term key send nothing.
	keepAlive(t, s, "a/1", T)
	keepAlive(t, p, "b/1", T)
	if _, err := s.Confirm(ctx, "a/1", "x", 0, t1); err != nil {
		t.Fatal(err)
	}
	setSlots(t, s, 2)
	claim(t, s, "a/1", 0)
	claim(t, p, "b/1", 1)
	if err := s.ReleaseSlot(ctx, "a/1", 0); err != nil {
		t.Fatal(err)
	}
	e.put(t, holderKey(e.prefix, "x", 5), rv(1, "z/1"))
	outside := []string{prefix + "x", prefix + "x/0/split", prefix + "x/07", prefix + "x/07/term", prefix + "generation/0/term"}
	for _, k := range outside {
		e.put(t, k, rv(1, "z/1"))
	}
	malformed := termKey(e.prefix, "x", 7)
	e.put(t, malformed, "bad")

	// 2: a grant through another Store.
	t2 := acquire(t, p, "b/1", "y", 3)
	sent("grant through the other Store", e.holding(t, "y", 3))

	// 3: a Release.
	release(t, s, "a/1", "x", 0, t1)
	sent("release", tenure.Holding{Space: "x", Shard: 0, Term: t1, Version: e.holding(t, "x", 0).Version})

	// 4: a raw put of a term key.
	rev := e.rawTxn(t, clientv3.OpPut(termKey(e.prefix, "z", 2), rv(7, "c/1")))
	sent("raw term-key put", tenure.Holding{Space: "z", Shard: 2, Holder: "c/1", Term: 7, Version: uint64(max(rev, 0))})

	// A revoked lease, and an expired one, send nothing.
	if _, err := e.raw.Revoke(ctx, e.sessionLease(t, "b/1")); err != nil {
		t.Fatal(err)
	}
	short, err := e.raw.Grant(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	e.put(t, holderKey(e.prefix, "w", 0), rv(1, "d/1"), clientv3.WithLease(short.ID))
	for deadline := time.Now().Add(watchWait); e.get(t, holderKey(e.prefix, "w", 0)) != nil; {
		if time.Now().After(deadline) {
			t.Fatalf("the holder key on a lease of 1 s still exists after %v", watchWait)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 5: a grant of the shard whose holder's lease was revoked.
	t5 := acquire(t, s, "a/1", "y", 3)
	if t5 <= t2 {
		t.Fatalf("term %d after %d", t5, t2)
	}
	sent("grant after a revocation", e.holding(t, "y", 3))

	// 6: a raw deletion of the record.
	rev = e.rawTxn(t, clientv3.OpDelete(holderKey(e.prefix, "y", 3)), clientv3.OpDelete(termKey(e.prefix, "y", 3)))
	sent("raw deletion", tenure.Holding{Space: "y", Shard: 3, Version: uint64(max(rev, 0))})

	wantQuiet(t, "after the six values (first channel)", ch1, 500*time.Millisecond)
	wantQuiet(t, "after the six values (second channel)", ch2, 100*time.Millisecond)

	var want []string
	for _, k := range outside {
		want = append(want, "etcd: WatchHolders skips a key outside the key layout "+k)
	}
	want = append(want, fmt.Sprintf("etcd: WatchHolders skips a value that does not parse %s: etcd: key %s: invalid value %q", malformed, malformed, "bad"))
	got := logs.warnings()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("warnings\n%q\nwant\n%q", got, want)
	}
}

// TestATETC17WatchCloses checks ETC-420 on a server: a WatchHolders channel closes, and its watch
// is canceled, when its start revision is compacted (with no value, though records changed
// after WatchHolders read), when 1025 changes go unread (after the first 1024, in order), when
// its context ends, when a watch response reports an error (after the values before it) and
// when the watch channel closes; and WatchHolders fails when its read fails. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC17WatchCloses(t *testing.T) {
	etcdEndpoints(t)

	t.Run("Compacted", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		var compacted, from int64
		ctxs := make(chan context.Context, 1)
		// Between WatchHolders' read and its watch, two records change and the server compacts
		// its history up to the second change: the watch's start revision is compacted.
		rec.watchWith(func(inner clientv3.Watcher, ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
			from = clientv3.OpGet(key, opts...).Rev()
			e.rawTxn(t, clientv3.OpPut(termKey(e.prefix, "x", 0), rv(1, "a/1")))
			compacted = e.rawTxn(t, clientv3.OpPut(termKey(e.prefix, "x", 1), rv(1, "a/1")))
			if _, err := e.raw.Compact(t.Context(), compacted); err != nil {
				t.Errorf("compact: %v", err)
			}
			ctxs <- ctx
			return inner.Watch(ctx, key, opts...)
		})
		ch := watchHolders(t, s, t.Context())
		if from >= compacted {
			t.Fatalf("the watch starts at %d, not below the compaction at %d", from, compacted)
		}
		wantDone(t, "compacted", <-ctxs)
		wantClosed(t, "compacted", ch)
	})

	t.Run("Full", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		ctxs := keepWatch(rec)
		ch := watchHolders(t, s, t.Context())
		// 1025 records change, shards 1000 to 2024, whose keys sort as their numbers, 100 to a
		// transaction: the 1024th and 1025th values share the last transaction's revision.
		var revs []int64
		for first := 1000; first <= 2024; first += 100 {
			var ops []clientv3.Op
			for shard := first; shard < min(first+100, 2025); shard++ {
				ops = append(ops, clientv3.OpPut(termKey(e.prefix, "x", shard), rv(1, "a/1")))
			}
			revs = append(revs, e.rawTxn(t, ops...))
		}
		wantDone(t, "1025 unread changes", <-ctxs)
		if n := len(ch); n != holderBuffer {
			t.Fatalf("the channel holds %d values, want %d", n, holderBuffer)
		}
		for i := range holderBuffer {
			want := tenure.Holding{Space: "x", Shard: 1000 + i, Holder: "a/1", Term: 1, Version: uint64(max(revs[i/100], 0))}
			nextHolding(t, fmt.Sprintf("value %d", i+1), ch, want)
		}
		wantClosed(t, "after 1024 values", ch)
	})

	t.Run("Context", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		keepAlive(t, s, "a/1", T)
		ctxs := keepWatch(rec)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch := watchHolders(t, s, ctx)
		acquire(t, s, "a/1", "x", 0)
		nextHolding(t, "grant", ch, e.holding(t, "x", 0))
		cancel()
		wantDone(t, "context ended", <-ctxs)
		wantClosed(t, "context ended", ch)
	})

	// fake returns a watchFunc whose watch sends resps and then closes, and the channel on which
	// it sends the watch's context.
	fake := func(resps ...clientv3.WatchResponse) (watchFunc, <-chan context.Context) {
		ctxs := make(chan context.Context, 1)
		return func(_ clientv3.Watcher, ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
			ctxs <- ctx
			wch := make(chan clientv3.WatchResponse, len(resps))
			for _, r := range resps {
				wch <- r
			}
			close(wch)
			return wch
		}, ctxs
	}

	t.Run("Error", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		put := &clientv3.Event{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{
			Key: []byte(termKey(e.prefix, "x", 0)), Value: []byte(rv(3, "a/1")), ModRevision: 1 << 40,
		}}
		later := &clientv3.Event{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{
			Key: []byte(termKey(e.prefix, "x", 1)), Value: []byte(rv(3, "a/1")), ModRevision: 1<<40 + 1,
		}}
		f, ctxs := fake(
			clientv3.WatchResponse{Events: []*clientv3.Event{put}},
			clientv3.WatchResponse{Canceled: true},
			clientv3.WatchResponse{Events: []*clientv3.Event{later}},
		)
		rec.watchWith(f)
		ch := watchHolders(t, s, t.Context())
		nextHolding(t, "before the error", ch, tenure.Holding{Space: "x", Shard: 0, Holder: "a/1", Term: 3, Version: 1 << 40})
		wantDone(t, "watch error", <-ctxs)
		wantClosed(t, "watch error", ch)
	})

	t.Run("WatchEnds", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		f, ctxs := fake()
		rec.watchWith(f)
		ch := watchHolders(t, s, t.Context())
		wantDone(t, "watch channel closed", <-ctxs)
		wantClosed(t, "watch channel closed", ch)
	})

	t.Run("ReadFails", func(t *testing.T) {
		e := newEtcd(t)
		c, rec := e.client(t)
		s := NewStore(c, e.prefix)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		rec.onRequest(func(r request) {
			if r.name == "KV.Get" {
				cancel()
			}
		})
		ch, err := s.WatchHolders(ctx)
		if ch != nil || errText(err) != "etcd: WatchHolders: context canceled" {
			t.Errorf("WatchHolders with a failing read = %v, %s, want nil, etcd: WatchHolders: context canceled", ch, errText(err))
		}
		wantRequests(t, "failing read", rec, "KV.Get")
	})
}

// requiresLeader reports whether ctx, a watch's context, carries clientv3.WithRequireLeader's
// metadata.
func requiresLeader(ctx context.Context) bool {
	md, _ := metadata.FromOutgoingContext(ctx)
	return slices.Equal(md.Get(rpctypes.MetadataRequireLeaderKey), []string{rpctypes.MetadataHasLeader})
}

// TestWatchHoldersGroups checks ETC-400's watch context and ETC-410's grouping on one watch
// response of two revisions whose events are out of key order: the watch requires a leader; per
// revision, one value per record whose term key the revision put or deleted, records in the byte
// order of their holder keys, revisions in order; a holder-key event alone sends nothing. Ending
// ctx closes the channel though the watch channel stays open.
func TestWatchHoldersGroups(t *testing.T) {
	e := newEtcd(t)
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	ev := func(typ mvccpb.Event_EventType, key, value string, rev int64) *clientv3.Event {
		return &clientv3.Event{Type: typ, Kv: &mvccpb.KeyValue{Key: []byte(key), Value: []byte(value), ModRevision: rev}}
	}
	put, del := clientv3.EventTypePut, clientv3.EventTypeDelete
	const r1, r2 = 1 << 40, 1<<40 + 1
	resp := clientv3.WatchResponse{Events: []*clientv3.Event{
		ev(del, termKey(e.prefix, "y", 0), "", r1),
		ev(put, termKey(e.prefix, "x", 2), rv(4, "b/1"), r1),
		ev(put, holderKey(e.prefix, "x", 1), rv(4, "b/1"), r1),
		ev(put, termKey(e.prefix, "x", 10), rv(3, "a/1"), r1),
		ev(del, holderKey(e.prefix, "x", 1), "", r2),
		ev(put, termKey(e.prefix, "x", 1), clearedValue(5), r2),
	}}
	leader := make(chan bool, 1)
	rec.watchWith(func(_ clientv3.Watcher, ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
		leader <- requiresLeader(ctx)
		wch := make(chan clientv3.WatchResponse, 1)
		wch <- resp
		return wch
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch := watchHolders(t, s, ctx)
	if !<-leader {
		t.Error("the watch does not require a leader")
	}
	for i, want := range []tenure.Holding{
		{Space: "x", Shard: 10, Holder: "a/1", Term: 3, Version: r1},
		{Space: "x", Shard: 2, Holder: "b/1", Term: 4, Version: r1},
		{Space: "y", Shard: 0, Version: r1},
		{Space: "x", Shard: 1, Term: 5, Version: r2},
	} {
		nextHolding(t, fmt.Sprintf("value %d", i+1), ch, want)
	}
	wantQuiet(t, "after the response", ch, 200*time.Millisecond)
	cancel()
	wantClosed(t, "context ended", ch)
}
