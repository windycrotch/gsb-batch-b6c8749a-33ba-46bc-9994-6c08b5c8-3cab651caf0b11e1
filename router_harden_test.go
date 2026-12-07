// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package tenure

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// checkNoCorrection fails t unless r has no correction a query can read: every space's live
// counter is 0 and its Table shows no corrected shard.
func checkNoCorrection(t *testing.T, r *Router) {
	t.Helper()
	for _, h := range r.spaces {
		if n := h.live.Load(); n != 0 {
			t.Errorf("%s: %d live corrections, want 0", h.name, n)
		}
	}
	for _, sp := range r.Table().Spaces {
		for shard, route := range sp.Routes {
			if route.Corrected != "" {
				t.Errorf("%s/%d: Table shows correction %q", sp.Name, shard, route.Corrected)
			}
		}
	}
}

// TestRouterCorrectRefusalsLeaveNoState checks that every Correct refusal — before the first
// view, for an unknown space, for a shard outside the space, for an address no member of the
// view has, and after Close — records nothing a query can read, and changes no route.
func TestRouterCorrectRefusalsLeaveNoState(t *testing.T) {
	r := newTestRouter(t, routerSpaces())
	if r.Correct("orders", 0, "n1:80") {
		t.Fatal("Correct before the first view = true")
	}
	checkNoCorrection(t, r)

	applyAt(r, plainView(1, "n1", "n2", "n3"), 0)
	shard := shardOwnedBy(t, r, "n1")
	want := routesOf(r, "orders", 8)
	for name, ok := range map[string]bool{
		"unknown space":       r.Correct("carts", shard, "n2:80"),
		"negative shard":      r.Correct("orders", -1, "n2:80"),
		"shard outside":       r.Correct("orders", 8, "n2:80"),
		"address not in view": r.Correct("orders", shard, "n9:80"),
		"empty address":       r.Correct("orders", shard, ""),
	} {
		if ok {
			t.Errorf("Correct with %s = true", name)
		}
	}
	checkNoCorrection(t, r)
	if got := routesOf(r, "orders", 8); !slicesEqual(got, want) {
		t.Fatal("a refused Correct changed a route")
	}

	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.Correct("orders", shard, "n2:80") {
		t.Fatal("Correct after Close = true")
	}
	checkNoCorrection(t, r)
}

// TestRouterCloseRacesPublishAndCorrect closes the Router while the builder is about to publish
// a snapshot and a Correct and a Subscribe are in flight, and checks that afterwards every
// lookup returns ErrClosed, the racing correction left nothing behind, the subscriber's channel
// is closed exactly once and a second Close returns nil.
func TestRouterCloseRacesPublishAndCorrect(t *testing.T) {
	r, src := newSourceRouter(t, routerSpaces())
	src.put(plainView(1, "n1", "n2", "n3"))
	waitApplied(t, r, 1)
	h, _ := r.Space("orders")
	shard := shardOwnedBy(t, r, "n1")

	// Hold the builder just before it applies view 2, with mu held, so that Close, Correct and
	// Subscribe all race the publish.
	entered := make(chan struct{})
	release := make(chan struct{})
	r.mu.Lock()
	r.testApplyHook = func(v core.View) {
		if v.Version == 2 {
			close(entered)
			<-release
		}
	}
	r.mu.Unlock()
	src.put(plainView(2, "n1", "n2", "n3"))
	<-entered

	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	subbed := make(chan (<-chan uint64), 1)
	go func() { subbed <- r.Subscribe() }()
	// Correct takes no lock: it records into snapshot 1, which the publish of view 2 drops.
	if !r.Correct("orders", shard, "n2:80") {
		t.Fatal("Correct before the close lands = false")
	}
	close(release)
	if err := <-closed; err != nil {
		t.Fatalf("Close = %v", err)
	}
	for range <-subbed { // the publish may have sent a version; Close must have closed the channel
	}
	if _, ok := <-r.Subscribe(); ok {
		t.Fatal("Subscribe after Close returned an open channel")
	}

	// No lookup returns a member after Close, the corrected shard included.
	for shard := range 8 {
		if m, err := r.RouteShard("orders", shard); !errors.Is(err, ErrClosed) {
			t.Errorf("RouteShard(orders, %d) after Close = %+v, %v, want ErrClosed", shard, m, err)
		}
	}
	for name, err := range map[string]error{
		"Route":            second(r.Route("orders", "k1")),
		"Route unknown":    second(r.Route("carts", "k1")),
		"RouteSpace.Route": second(h.Route("k1")),
		"Space":            second(r.Space("orders")),
		"Ready":            r.Ready(context.Background()),
	} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s after Close = %v, want ErrClosed", name, err)
		}
	}
	if r.Correct("orders", shard, "n2:80") {
		t.Error("Correct after Close = true")
	}
	checkNoCorrection(t, r)
	if err := r.Close(); err != nil {
		t.Errorf("second Close = %v", err)
	}
}

// TestRouterCloseConcurrent runs lookups, Corrects and Subscribes from many goroutines while
// snapshots are published and the Router is closed, for the race detector: no lookup after Close
// may return a member, and no Subscribe channel may be closed twice.
func TestRouterCloseConcurrent(t *testing.T) {
	r := newTestRouter(t, routerSpaces())
	applyAt(r, plainView(1, "n1", "n2", "n3"), 0)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				switch (g + i) % 4 {
				case 0:
					r.Correct("orders", i%8, "n"+strconv.Itoa(1+i%3)+":80")
				case 1:
					_, _ = r.Route("orders", "k"+strconv.Itoa(i))
				case 2:
					_, _ = r.RouteShard("markets", i%64)
				case 3:
					for range r.Subscribe() { // versions until Close
					}
				}
			}
		}()
	}
	for i := range 100 {
		applyAt(r, plainView(uint64(i+2), "n1", "n2", "n3"), time.Duration(i)*time.Millisecond)
		if i == 50 {
			go func() { _ = r.Close() }()
		}
	}
	_ = r.Close()
	close(stop)
	wg.Wait()
	for shard := range 8 {
		if _, err := r.RouteShard("orders", shard); !errors.Is(err, ErrClosed) {
			t.Fatalf("RouteShard(orders, %d) after Close = %v, want ErrClosed", shard, err)
		}
	}
}

// TestRouterReconnectKeepsLastTable checks that while its watch is down the Router keeps
// answering from its last table — under concurrent lookups, and for a correction made during
// the outage — and that the view of the re-established watch takes effect: the correction dies
// with the old snapshot, the routes follow the new view and the Router is fresh again.
func TestRouterReconnectKeepsLastTable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retry := core.DefaultTiming.RetryPeriod
		sink := &eventSink{}
		src := &routerSource{}
		r, err := NewRouter(src, routerSpaces(), WithRouterEvents(sink.add))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		src.put(plainView(1, "n1", "n2", "n3"))
		synctest.Wait()
		want := routesOf(r, "orders", 8)
		sink.take()

		// The watch ends and every re-Watch fails: the Router stays stale on its last table.
		src.mu.Lock()
		src.failN, src.err = 1000, errors.New("unavailable")
		src.mu.Unlock()
		src.closeAll()
		synctest.Wait()
		if !r.Stale() {
			t.Fatal("not stale after the watch ended")
		}

		// Lookups during the outage, from several goroutines, always see the last table.
		var bad atomic.Int64
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for g := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					shard := (g + i) % 8
					m, err := r.RouteShard("orders", shard)
					if err != nil || m.ID+"@-1" != want[shard] {
						bad.Add(1)
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}
		time.Sleep(3 * retry) // several re-Watches fail meanwhile
		synctest.Wait()
		close(stop)
		wg.Wait()
		if n := bad.Load(); n != 0 {
			t.Fatalf("%d lookups during the outage did not match the last table", n)
		}
		if !r.Stale() || r.Version() != 1 {
			t.Fatalf("during the outage: stale %v, version %d; want stale, 1", r.Stale(), r.Version())
		}
		if got := routesOf(r, "orders", 8); !slicesEqual(got, want) {
			t.Fatal("the table changed during the outage")
		}

		// A correction made during the outage lives on the same snapshot and wins.
		shard := shardOwnedBy(t, r, "n1")
		if !r.Correct("orders", shard, "n2:80") {
			t.Fatal("Correct during the outage = false")
		}
		if m, _ := r.RouteShard("orders", shard); m.ID != "n2" {
			t.Fatalf("corrected shard during the outage routes to %s", m.ID)
		}

		// The watch comes back with a new view: it takes effect, the correction dies with the
		// old snapshot, and the Router is fresh.
		src.mu.Lock()
		src.failN = 0
		src.mu.Unlock()
		v := plainView(2, "n2", "n3", "n4") // n1 has left
		src.put(v)
		time.Sleep(retry)
		synctest.Wait()
		if r.Stale() {
			t.Fatal("stale after the watch recovered")
		}
		if r.Version() != 2 {
			t.Fatalf("Version() = %d after the recovery, want 2", r.Version())
		}
		checkLikeNode(t, r, routerSpaces(), v, time.Now())
		checkNoCorrection(t, r)

		var kinds []RouterEventKind
		for _, e := range sink.take() {
			kinds = append(kinds, e.Kind)
		}
		wantKinds := []RouterEventKind{RouterEventStale, RouterEventCorrected, RouterEventView,
			RouterEventRebuilt, RouterEventRebuilt, RouterEventFresh}
		if !slices.Equal(kinds, wantKinds) {
			t.Fatalf("events %v, want %v", kinds, wantKinds)
		}
	})
}

// TestRouterCloseWhileStale closes the Router while its watch is down and a re-Watch is pending:
// Close does not wait for the retry, and afterwards lookups, Ready and the subscribers report
// the Router closed.
func TestRouterCloseWhileStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, src := newSourceRouter(t, routerSpaces())
		src.put(plainView(1, "n1", "n2"))
		synctest.Wait()
		sub := r.Subscribe()
		if got := <-sub; got != 1 {
			t.Fatalf("Subscribe got %d, want 1", got)
		}
		src.mu.Lock()
		src.failN, src.err = 1000, errors.New("unavailable")
		src.mu.Unlock()
		src.closeAll()
		synctest.Wait()
		if !r.Stale() {
			t.Fatal("not stale after the watch ended")
		}

		at := time.Now()
		if err := r.Close(); err != nil {
			t.Fatalf("Close = %v", err)
		}
		if d := time.Since(at); d != 0 {
			t.Errorf("Close while stale took %v, want 0: it must not wait for the retry", d)
		}
		if _, err := r.Route("orders", "k1"); !errors.Is(err, ErrClosed) {
			t.Errorf("Route after Close = %v, want ErrClosed", err)
		}
		if err := r.Ready(context.Background()); !errors.Is(err, ErrClosed) {
			t.Errorf("Ready after Close = %v, want ErrClosed", err)
		}
		if _, ok := <-sub; ok {
			t.Error("a Subscribe channel is open after Close")
		}
		if err := r.Close(); err != nil {
			t.Errorf("second Close = %v", err)
		}
	})
}
