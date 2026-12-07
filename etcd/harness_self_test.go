// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"slices"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// recordingTB is a testing.TB that records how a helper ended. Fatal and Skip end the calling
// goroutine as testing.T's do, so the helper must run on a goroutine of its own.
type recordingTB struct {
	testing.TB
	failed  bool
	skipped bool
	msg     string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fatal(args ...any) { r.end(&r.failed, fmt.Sprint(args...)) }

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.end(&r.failed, fmt.Sprintf(format, args...))
}

func (r *recordingTB) FailNow() { r.end(&r.failed, "") }

func (r *recordingTB) Skip(args ...any) { r.end(&r.skipped, fmt.Sprint(args...)) }

func (r *recordingTB) Skipf(format string, args ...any) {
	r.end(&r.skipped, fmt.Sprintf(format, args...))
}

func (r *recordingTB) SkipNow() { r.end(&r.skipped, "") }

func (r *recordingTB) end(flag *bool, msg string) {
	*flag, r.msg = true, msg
	runtime.Goexit()
}

// TestATREP17EtcdHelper checks REP-400's helper (AT-REP-17): it skips without the server
// variable, fails without it when TENURE_TEST_EXTERNAL=1, fails on any other
// TENURE_TEST_EXTERNAL than empty, 0 or 1, and returns the endpoints of a set value.
func TestATREP17EtcdHelper(t *testing.T) {
	const (
		skip    = envEtcd + " is not set; this test needs an etcd server (see .github/CONTRIBUTING.md)"
		missing = envEtcd + " is not set and TENURE_TEST_EXTERNAL=1"
		invalid = `invalid TENURE_TEST_EXTERNAL="yes": want 0 or 1`
		one     = "http://127.0.0.1:2379"
		two     = "http://127.0.0.1:2379,http://127.0.0.1:22379"
	)
	tests := []struct {
		name     string
		value    string
		external string
		want     []string // the returned endpoints
		msg      string   // the message of a failure or a skip
		failed   bool
		skipped  bool
	}{
		{name: "unset", msg: skip, skipped: true},
		{name: "unset, external 0", external: "0", msg: skip, skipped: true},
		{name: "unset, external 1", external: "1", msg: missing, failed: true},
		{name: "unset, external yes", external: "yes", msg: invalid, failed: true},
		{name: "set, external yes", value: one, external: "yes", msg: invalid, failed: true},
		{name: "set", value: one, want: []string{one}},
		{name: "set, external 0", value: one, external: "0", want: []string{one}},
		{name: "set, external 1", value: one, external: "1", want: []string{one}},
		{name: "two endpoints", value: two, external: "1", want: []string{"http://127.0.0.1:2379", "http://127.0.0.1:22379"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(envEtcd, tt.value)
			t.Setenv(envExternal, tt.external)
			tb := &recordingTB{TB: t}
			var got []string
			done := make(chan struct{})
			go func() {
				defer close(done)
				got = etcdEndpoints(tb)
			}()
			<-done
			if tb.failed != tt.failed || tb.skipped != tt.skipped {
				t.Fatalf("failed, skipped = %v, %v (%q), want %v, %v", tb.failed, tb.skipped, tb.msg, tt.failed, tt.skipped)
			}
			if tt.failed || tt.skipped {
				if tb.msg != tt.msg {
					t.Errorf("message = %q, want %q", tb.msg, tt.msg)
				}
				return
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("etcdEndpoints = %q, want %q", got, tt.want)
			}
		})
	}
}

var prefixForm = regexp.MustCompile(`^/tenure-test/[0-9a-f]{8}$`)

// errFake is the error of a replaced request.
var errFake = errors.New("fake")

// TestHarness checks the harness on a server: the prefix form, the recorder's requests, reset,
// hook, failures, watch replacement and keep-alive replacement, the wrapped client's working
// requests, and the deletion of the prefix's keys when the test ends.
func TestHarness(t *testing.T) {
	etcdEndpoints(t)
	var prefix string
	ran := false
	t.Run("prefix", func(t *testing.T) {
		e := newEtcd(t)
		prefix = e.prefix
		if !prefixForm.MatchString(e.prefix) {
			t.Errorf("prefix %q, want /tenure-test/<8 hex>", e.prefix)
		}
		c, rec := e.client(t)
		ctx := t.Context()
		key := e.prefix + "/k"
		if _, err := c.Put(ctx, key, "1"); err != nil {
			t.Fatal(err)
		}
		lease, err := c.Grant(ctx, 5)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Txn(ctx).If(clientv3.Compare(clientv3.Value(key), "=", "1")).
			Then(clientv3.OpPut(key, "2", clientv3.WithLease(lease.ID))).Commit(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.KeepAliveOnce(ctx, lease.ID); err != nil {
			t.Fatal(err)
		}
		if got, want := rec.names(), []string{"KV.Put", "Lease.Grant", "KV.Txn", "Lease.KeepAliveOnce"}; !slices.Equal(got, want) {
			t.Errorf("requests = %q, want %q", got, want)
		}
		reqs := rec.requests()
		if reqs[0].key != key || len(reqs[2].cmps) != 1 || len(reqs[2].then) != 1 || !reqs[2].then[0].IsPut() || reqs[3].lease != lease.ID {
			t.Errorf("requests = %+v", reqs)
		}
		if kv := e.get(t, key); kv == nil || string(kv.Value) != "2" || kv.Lease != int64(lease.ID) {
			t.Errorf("key = %v, want 2 with the lease", kv)
		}
		if _, granted := e.ttl(t, lease.ID); granted != 5 {
			t.Errorf("granted TTL = %d, want 5", granted)
		}
		rec.reset()
		if rec.count() != 0 {
			t.Errorf("count after reset = %d, want 0", rec.count())
		}

		// A hook runs before the request is sent: a request it holds back has not taken effect.
		release := make(chan struct{})
		var seen []string
		rec.onRequest(func(r request) {
			seen = append(seen, r.name)
			if r.name == "KV.Delete" {
				<-release
			}
		})
		done := make(chan error, 1)
		go func() {
			_, err := c.Delete(ctx, key)
			done <- err
		}()
		time.Sleep(100 * time.Millisecond)
		if kv := e.get(t, key); kv == nil {
			t.Error("the key is gone while the Delete is held")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		rec.onRequest(nil)
		if !slices.Equal(seen, []string{"KV.Delete"}) {
			t.Errorf("hook saw %q", seen)
		}

		// watchWith replaces a watch's channel, and gets the inner Watcher and the watch's ctx.
		rec.reset()
		fake := make(chan clientv3.WatchResponse)
		close(fake)
		var inner clientv3.Watcher
		rec.watchWith(func(w clientv3.Watcher, wctx context.Context, k string, _ ...clientv3.OpOption) clientv3.WatchChan {
			inner = w
			if wctx != ctx || k != key {
				t.Errorf("watchWith got %v and %q, want the test's ctx and %q", wctx, k, key)
			}
			return fake
		})
		if wch := c.Watch(ctx, key); wch != fake {
			t.Error("Watch with watchWith set did not return the replacement channel")
		}
		rec.watchWith(nil)
		if inner == nil || inner == c.Watcher {
			t.Errorf("watchWith got the Watcher %v, want the wrapped one", inner)
		}
		put, err := e.raw.Put(ctx, key, "3")
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithCancel(ctx)
		wch := c.Watch(wctx, key, clientv3.WithRev(put.Header.Revision))
		if resp := <-wch; len(resp.Events) != 1 || string(resp.Events[0].Kv.Value) != "3" {
			t.Errorf("watch after watchWith(nil) got %+v, want the put of 3", resp)
		}
		cancel()
		wantRequests(t, "watchWith", rec, "Watcher.Watch", "Watcher.Watch")

		// keepAliveWith replaces a keep-alive's channel and error, and gets the inner Lease.
		rec.reset()
		var innerLease clientv3.Lease
		rec.keepAliveWith(func(l clientv3.Lease, kctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
			innerLease = l
			if kctx != ctx || id != lease.ID {
				t.Errorf("keepAliveWith got %v and lease %016x, want the test's ctx and %016x", kctx, int64(id), int64(lease.ID))
			}
			return nil, errFake
		})
		if kch, err := c.KeepAlive(ctx, lease.ID); kch != nil || err != errFake {
			t.Errorf("KeepAlive with keepAliveWith set = %v, %v, want nil, %v", kch, err, errFake)
		}
		rec.keepAliveWith(nil)
		if innerLease == nil || innerLease == c.Lease {
			t.Errorf("keepAliveWith got the Lease %v, want the wrapped one", innerLease)
		}
		kctx, kcancel := context.WithCancel(ctx)
		kch, err := c.KeepAlive(kctx, lease.ID)
		if err != nil {
			t.Fatal(err)
		}
		if resp := <-kch; resp == nil || resp.ID != lease.ID {
			t.Errorf("keep-alive after keepAliveWith(nil) got %+v, want a renewal of %016x", resp, int64(lease.ID))
		}
		kcancel()
		wantRequests(t, "keepAliveWith", rec, "Lease.KeepAlive", "Lease.KeepAlive")

		// failWith fails the requests it names, without sending them.
		rec.reset()
		rec.failWith(func(r request) error {
			if r.name == "KV.Put" {
				return errFake
			}
			return nil
		})
		if _, err := c.Put(ctx, key, "failed"); err != errFake {
			t.Errorf("Put with failWith set = %v, want %v", err, errFake)
		}
		if _, err := c.Get(ctx, key); err != nil {
			t.Errorf("Get with failWith set for puts = %v, want nil", err)
		}
		rec.failWith(nil)
		if kv := e.get(t, key); kv == nil || string(kv.Value) != "3" {
			t.Errorf("key after a failed Put = %v, want 3", kv)
		}
		wantRequests(t, "failWith", rec, "KV.Put", "KV.Get")

		e.put(t, e.prefix+"/a/b", "4")
		ran = true
	})
	if !ran {
		return
	}
	// The subtest's cleanup deleted the prefix's keys; ask the server through a new test prefix.
	e := newEtcd(t)
	resp, err := e.raw.Get(t.Context(), prefix+"/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	if resp.Count != 0 {
		t.Errorf("%d keys of %s still exist after its test ended", resp.Count, prefix)
	}
}
