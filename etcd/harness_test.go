// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

// The test harness (ETC-800).
//
// A test that talks to etcd starts with newEtcd(t), which calls REP-400's helper etcdEndpoints
// first, so the test skips (or fails, with TENURE_TEST_EXTERNAL=1) when no server is configured.
// It gets a fresh prefix /tenure-test/<8 lowercase hex>, whose keys are deleted when the test
// ends, and a raw client:
//
//	e := newEtcd(t)
//	e.prefix             // the test's prefix
//	e.raw                // a client whose requests are not recorded, for the test's own requests
//	c, rec := e.client(t)  // a new client whose KV, Lease and Watcher fields record into rec
//	e.get(t, key)        // the key's current value (nil when absent), through e.raw
//	e.ttl(t, lease)      // the lease's remaining TTL and its granted TTL, through e.raw
//
// The Store and the Members send every request through the KV, Lease and Watcher fields of
// their client, read at call time, so a test sees each request by replacing those fields with
// recording wrappers:
//
//	wrap(c, rec)        // replaces c.KV, c.Lease and c.Watcher with wrappers recording into rec
//	offlineClient(rec)  // a client with no connection whose fields are such wrappers
//
// Each wrapper records a request before it sends it: its name (a method of KV, Lease or Watcher,
// such as "KV.Txn" or "Lease.KeepAliveOnce"; a transaction is recorded at Commit), its key or
// lease, and a transaction's comparisons and operations:
//
//	rec.requests()   the recorded requests, in the order they started
//	rec.names()      their names
//	rec.count()      how many there are
//	rec.reset()      forgets them
//	rec.onRequest(f) calls f(r) after recording each later request r and before sending it, on
//	                 the caller's goroutine; f may block or write through e.raw, for example a
//	                 key before each commit (r.name "KV.Txn" with a put in r.then). nil removes it.
//	rec.keepAliveWith(f) makes each later Lease.KeepAlive of rec's clients return
//	                 f(inner, ctx, lease) instead of the inner Lease's channel and error; f may
//	                 call inner.KeepAlive itself and pass its responses on. nil removes it.
//	rec.failWith(f) makes each later request r of rec's clients, but a watch, return the error
//	                 f(r) without sending it, when that is not nil. nil removes it.
//	rec.watchWith(f) makes each later watch of rec's clients return f(inner, ctx, key, opts...)
//	                 instead of the inner Watcher's channel; f may call inner.Watch itself, keep
//	                 ctx (canceled once the watcher is done with the watch) or return a channel of
//	                 its own. nil removes it.
//
// The KV wrapper of AT-ETC-09 is such a hook: e.injectBeforeCommit(t, rec, key, v) puts key
// through e.raw before each later transaction of rec's clients that has a put among its
// operations commits, as a writer racing the Store would, and returns a function that reports
// how many puts it made; rec.onRequest(nil) stops it.
//
// Clients dial with a 5 s timeout and log nothing. Every client is closed when the test ends.
// Timing T is the timing of the tests.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/hmdsefi/tenure/core"
)

// The environment variables of REP-400.
const (
	envEtcd     = "TENURE_TEST_ETCD"
	envExternal = "TENURE_TEST_EXTERNAL"
)

// T is the timing of the tests (ETC-800).
var T = core.Timing{
	LeaseDuration: 3 * time.Second,
	RenewDeadline: 2 * time.Second,
	RetryPeriod:   500 * time.Millisecond,
	SlotGrace:     3 * time.Second,
}

// dialTimeout bounds how long a test's client dials etcd.
const dialTimeout = 5 * time.Second

// etcdEndpoints returns the client endpoints of the tests' etcd server, from the
// comma-separated TENURE_TEST_ETCD (REP-400). It fails the test when TENURE_TEST_EXTERNAL is
// neither empty, 0 nor 1, returns the endpoints when the variable is set, fails the test when it
// is not set and TENURE_TEST_EXTERNAL=1, and skips the test otherwise.
func etcdEndpoints(t testing.TB) []string {
	t.Helper()
	external := os.Getenv(envExternal)
	if external != "" && external != "0" && external != "1" {
		t.Fatalf("invalid %s=%q: want 0 or 1", envExternal, external)
	}
	if v := os.Getenv(envEtcd); v != "" {
		return strings.Split(v, ",")
	}
	if external == "1" {
		t.Fatalf("%s is not set and %s=1", envEtcd, envExternal)
	}
	t.Skipf("%s is not set; this test needs an etcd server (see .github/CONTRIBUTING.md)", envEtcd)
	return nil
}

// randomHex returns 8 random lower-case hex digits.
func randomHex() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b) // never fails
	return hex.EncodeToString(b)
}

// testEtcd is one test's prefix on the server.
type testEtcd struct {
	// endpoints are the server's endpoints.
	endpoints []string
	// prefix is the test's prefix, /tenure-test/<8 hex>; its keys are deleted when the test ends.
	prefix string
	// raw is a client whose requests are not recorded.
	raw *clientv3.Client
}

// newEtcd calls etcdEndpoints first, so the test skips or fails without a server, then returns
// a fresh prefix and a raw client. The prefix's keys are deleted when the test ends.
func newEtcd(t testing.TB) *testEtcd {
	t.Helper()
	e := &testEtcd{endpoints: etcdEndpoints(t), prefix: "/tenure-test/" + randomHex()}
	e.raw = e.dial(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := e.raw.Delete(ctx, e.prefix+"/", clientv3.WithPrefix()); err != nil {
			t.Errorf("delete the keys of %s: %v", e.prefix, err)
		}
	})
	return e
}

// dial returns a new client of the server, closed when the test ends.
func (e *testEtcd) dial(t testing.TB) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{Endpoints: e.endpoints, DialTimeout: dialTimeout, Logger: zap.NewNop()})
	if err != nil {
		t.Fatalf("connect to %s=%s: %v", envEtcd, strings.Join(e.endpoints, ","), err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// client returns a new client of the server whose KV, Lease and Watcher fields record into a new
// recorder, and that recorder. The client is closed when the test ends.
func (e *testEtcd) client(t testing.TB) (*clientv3.Client, *recorder) {
	t.Helper()
	rec := &recorder{}
	return wrap(e.dial(t), rec), rec
}

// get returns the key's current key-value through the raw client, nil when it is absent.
func (e *testEtcd) get(t testing.TB, key string) *mvccpb.KeyValue {
	t.Helper()
	resp, err := e.raw.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if len(resp.Kvs) == 0 {
		return nil
	}
	return resp.Kvs[0]
}

// put puts key with value v and options opts through the raw client.
func (e *testEtcd) put(t testing.TB, key, v string, opts ...clientv3.OpOption) {
	t.Helper()
	if _, err := e.raw.Put(context.Background(), key, v, opts...); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

// injectBeforeCommit makes rec put key with value v through the raw client before each later
// transaction of rec's clients that has a put among its operations commits (the KV wrapper of
// AT-ETC-09). It returns a function that reports how many puts it made. rec.onRequest(nil)
// stops it.
func (e *testEtcd) injectBeforeCommit(t testing.TB, rec *recorder, key, v string) func() int {
	t.Helper()
	var n atomic.Int64
	rec.onRequest(func(r request) {
		if r.name != "KV.Txn" || !slices.ContainsFunc(r.then, clientv3.Op.IsPut) {
			return
		}
		if _, err := e.raw.Put(context.Background(), key, v); err != nil {
			t.Errorf("inject a put of %s: %v", key, err)
			return
		}
		n.Add(1)
	})
	return func() int { return int(n.Load()) }
}

// ttl returns the lease's remaining TTL, in whole seconds as etcd reports it, -1 when etcd does
// not have the lease, and its granted TTL, through the raw client.
func (e *testEtcd) ttl(t testing.TB, lease clientv3.LeaseID) (remaining, granted int64) {
	t.Helper()
	resp, err := e.raw.TimeToLive(context.Background(), lease)
	if err != nil {
		t.Fatalf("TimeToLive of lease %016x: %v", int64(lease), err)
	}
	return resp.TTL, resp.GrantedTTL
}

// request is one request a wrapped client sent, as its wrapper saw it before sending it.
type request struct {
	// name is the method, "KV.Get", "Lease.Grant", "Watcher.Watch" and so on.
	name string
	// key is the key of a KV request other than Txn, or of a watch; "" otherwise.
	key string
	// lease is the lease of a Lease request that names one; 0 otherwise.
	lease clientv3.LeaseID
	// cmps, then and els are a transaction's comparisons and operations.
	cmps      []clientv3.Cmp
	then, els []clientv3.Op
}

// recorder records the requests of the wrappers of one or more clients.
type recorder struct {
	mu        sync.Mutex
	reqs      []request
	hook      func(r request)
	watch     watchFunc
	keepAlive keepAliveFunc
	fail      func(r request) error
}

// keepAliveFunc replaces a Lease.KeepAlive: it returns the channel and the error of the
// keep-alive of lease with ctx, which inner, the wrapped Lease, would otherwise make.
type keepAliveFunc func(inner clientv3.Lease, ctx context.Context, lease clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error)

// watchFunc replaces a watch: it returns the channel of the watch of key with opts and ctx, which
// inner, the wrapped Watcher, would otherwise make.
type watchFunc func(inner clientv3.Watcher, ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan

// record records req, then calls the hook, if any, before the wrapper sends req. It returns the
// error that failWith's function returns for req; the wrapper then returns it and sends nothing.
func (r *recorder) record(req request) error {
	r.mu.Lock()
	r.reqs = append(r.reqs, req)
	hook, fail := r.hook, r.fail
	r.mu.Unlock()
	if hook != nil {
		hook(req)
	}
	if fail != nil {
		return fail(req)
	}
	return nil
}

// failWith makes each later request r of the wrappers, but a watch, return f(r) without being
// sent when f(r) is not nil. nil removes it.
func (r *recorder) failWith(f func(r request) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail = f
}

// requests returns the recorded requests, in the order they started.
func (r *recorder) requests() []request {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]request(nil), r.reqs...)
}

// names returns the names of the recorded requests, in the order they started.
func (r *recorder) names() []string {
	var names []string
	for _, req := range r.requests() {
		names = append(names, req.name)
	}
	return names
}

// count returns how many requests were recorded.
func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.reqs)
}

// reset forgets the recorded requests.
func (r *recorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = nil
}

// onRequest makes f run after each later request is recorded and before it is sent, on the
// goroutine that sends it. nil removes it.
func (r *recorder) onRequest(f func(req request)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hook = f
}

// watchWith makes each later watch of the wrappers return f(inner, ctx, key, opts...) in place of
// the inner Watcher's channel. nil removes it.
func (r *recorder) watchWith(f watchFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.watch = f
}

// keepAliveWith makes each later Lease.KeepAlive of the wrappers return f(inner, ctx, lease) in
// place of the inner Lease's. nil removes it.
func (r *recorder) keepAliveWith(f keepAliveFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keepAlive = f
}

// wrap replaces the KV, Lease and Watcher fields of c with wrappers of them that record into
// rec, and returns c.
func wrap(c *clientv3.Client, rec *recorder) *clientv3.Client {
	c.KV = &recKV{KV: c.KV, rec: rec}
	c.Lease = &recLease{Lease: c.Lease, rec: rec}
	c.Watcher = &recWatcher{Watcher: c.Watcher, rec: rec}
	return c
}

// offlineClient returns a client with no connection whose KV, Lease and Watcher fields are
// wrappers recording into rec around nothing: a request is recorded and then panics.
func offlineClient(rec *recorder) *clientv3.Client {
	return wrap(&clientv3.Client{}, rec)
}

// recKV records the requests of a KV.
type recKV struct {
	clientv3.KV
	rec *recorder
}

func (k *recKV) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if err := k.rec.record(request{name: "KV.Put", key: key}); err != nil {
		return nil, err
	}
	return k.KV.Put(ctx, key, val, opts...)
}

func (k *recKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if err := k.rec.record(request{name: "KV.Get", key: key}); err != nil {
		return nil, err
	}
	return k.KV.Get(ctx, key, opts...)
}

func (k *recKV) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	if err := k.rec.record(request{name: "KV.Delete", key: key}); err != nil {
		return nil, err
	}
	return k.KV.Delete(ctx, key, opts...)
}

func (k *recKV) Compact(ctx context.Context, rev int64, opts ...clientv3.CompactOption) (*clientv3.CompactResponse, error) {
	if err := k.rec.record(request{name: "KV.Compact"}); err != nil {
		return nil, err
	}
	return k.KV.Compact(ctx, rev, opts...)
}

func (k *recKV) Do(ctx context.Context, op clientv3.Op) (clientv3.OpResponse, error) {
	if err := k.rec.record(request{name: "KV.Do", key: string(op.KeyBytes())}); err != nil {
		return clientv3.OpResponse{}, err
	}
	return k.KV.Do(ctx, op)
}

// Txn returns a transaction that records itself when it commits. It sends nothing: the inner
// KV's transaction is made at Commit.
func (k *recKV) Txn(ctx context.Context) clientv3.Txn {
	return &recTxn{ctx: ctx, kv: k}
}

// recTxn records a transaction at Commit, then commits it through the inner KV.
type recTxn struct {
	ctx       context.Context
	kv        *recKV
	cmps      []clientv3.Cmp
	then, els []clientv3.Op
}

func (t *recTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	t.cmps = append(t.cmps, cs...)
	return t
}

func (t *recTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	t.then = append(t.then, ops...)
	return t
}

func (t *recTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	t.els = append(t.els, ops...)
	return t
}

func (t *recTxn) Commit() (*clientv3.TxnResponse, error) {
	if err := t.kv.rec.record(request{name: "KV.Txn", cmps: t.cmps, then: t.then, els: t.els}); err != nil {
		return nil, err
	}
	return t.kv.KV.Txn(t.ctx).If(t.cmps...).Then(t.then...).Else(t.els...).Commit()
}

// recLease records the requests of a Lease.
type recLease struct {
	clientv3.Lease
	rec *recorder
}

func (l *recLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	if err := l.rec.record(request{name: "Lease.Grant"}); err != nil {
		return nil, err
	}
	return l.Lease.Grant(ctx, ttl)
}

func (l *recLease) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	if err := l.rec.record(request{name: "Lease.Revoke", lease: id}); err != nil {
		return nil, err
	}
	return l.Lease.Revoke(ctx, id)
}

func (l *recLease) TimeToLive(ctx context.Context, id clientv3.LeaseID, opts ...clientv3.LeaseOption) (*clientv3.LeaseTimeToLiveResponse, error) {
	if err := l.rec.record(request{name: "Lease.TimeToLive", lease: id}); err != nil {
		return nil, err
	}
	return l.Lease.TimeToLive(ctx, id, opts...)
}

func (l *recLease) Leases(ctx context.Context) (*clientv3.LeaseLeasesResponse, error) {
	if err := l.rec.record(request{name: "Lease.Leases"}); err != nil {
		return nil, err
	}
	return l.Lease.Leases(ctx)
}

func (l *recLease) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	if err := l.rec.record(request{name: "Lease.KeepAlive", lease: id}); err != nil {
		return nil, err
	}
	l.rec.mu.Lock()
	f := l.rec.keepAlive
	l.rec.mu.Unlock()
	if f != nil {
		return f(l.Lease, ctx, id)
	}
	return l.Lease.KeepAlive(ctx, id)
}

func (l *recLease) KeepAliveOnce(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseKeepAliveResponse, error) {
	if err := l.rec.record(request{name: "Lease.KeepAliveOnce", lease: id}); err != nil {
		return nil, err
	}
	return l.Lease.KeepAliveOnce(ctx, id)
}

// recWatcher records the requests of a Watcher.
type recWatcher struct {
	clientv3.Watcher
	rec *recorder
}

func (w *recWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	_ = w.rec.record(request{name: "Watcher.Watch", key: key})
	w.rec.mu.Lock()
	f := w.rec.watch
	w.rec.mu.Unlock()
	if f != nil {
		return f(w.Watcher, ctx, key, opts...)
	}
	return w.Watcher.Watch(ctx, key, opts...)
}

func (w *recWatcher) RequestProgress(ctx context.Context) error {
	if err := w.rec.record(request{name: "Watcher.RequestProgress"}); err != nil {
		return err
	}
	return w.Watcher.RequestProgress(ctx)
}
