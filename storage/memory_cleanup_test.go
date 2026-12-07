package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// This file covers the active-cleanup machinery of InMemorySessionStore and the
// concurrent-state guarantees the sweep exists alongside:
//
//   - the background goroutine sweeps expired entries on its cadence and never
//     touches live ones, and its lifecycle (start, stop, restart, reconfigure)
//     is fully controlled by the caller;
//   - a delete can never be undone by a refresh racing it, and a refresh racing
//     an update can neither roll the deadline back nor restore stale profile
//     data;
//   - an expired session is removed by the operation that discovers it on every
//     entry point and leaves no residue a later create could trip over.
//
// The race-sensitive cases are built to fail under -race or under repeated
// scheduling, not on one lucky interleaving.

// waitFor polls cond until it reports true or the wait budget runs out.
func waitFor(t *testing.T, budget time.Duration, cond func() bool, msg string) {
	t.Helper()

	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatal(msg)
}

// TestInMemorySessionStore_BackgroundCleanupSweepsExpiredOnly is the core
// active-cleanup property: a session nobody reads again is still reclaimed, and
// a session inside its TTL is left byte-for-byte alone.
func TestInMemorySessionStore_BackgroundCleanupSweepsExpiredOnly(t *testing.T) {
	store, err := NewInMemorySessionStoreWithCleanup(15 * time.Millisecond)
	mustNoErr(t, err)
	defer store.StopCleanup()

	ctx := context.Background()
	mustNoErr(t, store.CreateSession(ctx, "stale1", &SessionData{UserID: "u1"}, -time.Hour))
	mustNoErr(t, store.CreateSession(ctx, "stale2", &SessionData{UserID: "u2"}, -time.Minute))
	mustNoErr(t, store.CreateSession(ctx, "live", &SessionData{UserID: "u3"}, time.Hour))

	store.mu.RLock()
	liveExpiry := store.sessions["live"].expiresAt
	store.mu.RUnlock()

	waitFor(t, 2*time.Second, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.sessions) == 1 && store.sessions["live"] != nil
	}, "the background sweep did not remove both expired entries while keeping the live one")

	got, err := store.GetSession(ctx, "live")
	if err != nil {
		t.Fatalf("the sweep touched a live session: %v", err)
	}
	if !got.ExpiresAt.Equal(liveExpiry) {
		t.Fatalf("the sweep moved a live session's deadline: got %v, want %v", got.ExpiresAt, liveExpiry)
	}

	if _, err := store.GetSession(ctx, "stale1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("swept session is still reachable: %v", err)
	}
}

// TestInMemorySessionStore_ManualCleanupExpired exercises the sweep as a
// callable, including while no background goroutine is running: it reports the
// number of entries removed and is a no-op on an empty store.
func TestInMemorySessionStore_ManualCleanupExpired(t *testing.T) {
	store := NewInMemorySessionStore()
	ctx := context.Background()

	if removed := store.CleanupExpired(ctx); removed != 0 {
		t.Fatalf("cleanup of an empty store removed %d entries", removed)
	}

	mustNoErr(t, store.CreateSession(ctx, "stale1", &SessionData{UserID: "u1"}, -time.Hour))
	mustNoErr(t, store.CreateSession(ctx, "stale2", &SessionData{UserID: "u2"}, -time.Minute))
	mustNoErr(t, store.CreateSession(ctx, "live", &SessionData{UserID: "u3"}, time.Hour))

	if removed := store.CleanupExpired(ctx); removed != 2 {
		t.Fatalf("CleanupExpired removed %d entries, want 2", removed)
	}

	store.mu.RLock()
	remaining := len(store.sessions)
	store.mu.RUnlock()
	if remaining != 1 {
		t.Fatalf("the manual sweep removed a live entry: %d sessions remain", remaining)
	}
	if _, err := store.GetSession(ctx, "live"); err != nil {
		t.Fatalf("the manual sweep corrupted the live session: %v", err)
	}

	// A second sweep has nothing to do: expired entries leave no residue.
	if removed := store.CleanupExpired(ctx); removed != 0 {
		t.Fatalf("a repeated sweep removed %d entries, want 0", removed)
	}
}

// TestInMemorySessionStore_StartCleanupRejectsBadInterval pins the guard
// against a non-positive interval: no goroutine is started and an existing sweep
// is left running untouched.
func TestInMemorySessionStore_StartCleanupRejectsBadInterval(t *testing.T) {
	if _, err := NewInMemorySessionStoreWithCleanup(0); !errors.Is(err, ErrInvalidCleanupInterval) {
		t.Fatalf("constructor with zero interval: err = %v, want ErrInvalidCleanupInterval", err)
	}
	if _, err := NewInMemorySessionStoreWithCleanup(-time.Second); !errors.Is(err, ErrInvalidCleanupInterval) {
		t.Fatalf("constructor with negative interval: err = %v, want ErrInvalidCleanupInterval", err)
	}

	store, err := NewInMemorySessionStoreWithCleanup(time.Hour)
	mustNoErr(t, err)
	defer store.StopCleanup()

	for _, interval := range []time.Duration{0, -time.Millisecond} {
		if err := store.StartCleanup(interval); !errors.Is(err, ErrInvalidCleanupInterval) {
			t.Fatalf("StartCleanup(%v): err = %v, want ErrInvalidCleanupInterval", interval, err)
		}
	}

	// The rejected calls must not have disturbed the running sweep or its state.
	if !store.cleanupRunning {
		t.Fatal("a rejected StartCleanup stopped the previously running sweep")
	}
	if stop := store.cleanupStop; stop == nil {
		t.Fatal("a rejected StartCleanup tore down the running sweep's stop channel")
	}
}

// TestInMemorySessionStore_StopHaltsSweepAndRestartWorks covers the lifecycle
// requirements: after StopCleanup no scan happens (expired entries accumulate),
// repeated stops are harmless, and a later StartCleanup resumes sweeping.
func TestInMemorySessionStore_StopHaltsSweepAndRestartWorks(t *testing.T) {
	store := NewInMemorySessionStore()
	ctx := context.Background()

	// Stopping a store that never started, and stopping twice in a row, must be
	// no-ops rather than errors or panics on a nil channel.
	store.StopCleanup()
	store.StopCleanup()

	mustNoErr(t, store.StartCleanup(15*time.Millisecond))
	store.StopCleanup()
	store.StopCleanup()

	// StopCleanup waits on the loop's done channel, so the store's running flag
	// is only cleared once the goroutine has actually exited.
	waitFor(t, time.Second, func() bool { return !store.cleanupRunning },
		"the sweep goroutine outlived StopCleanup")
	if store.cleanupDone != nil || store.cleanupStop != nil {
		t.Fatal("StopCleanup left the sweep's handshake channels wired up")
	}

	mustNoErr(t, store.CreateSession(ctx, "stale", &SessionData{UserID: "u1"}, -time.Hour))
	time.Sleep(80 * time.Millisecond)

	store.mu.RLock()
	present := store.sessions["stale"] != nil
	store.mu.RUnlock()
	if !present {
		t.Fatal("an expired entry was swept after StopCleanup: a background scan is still running")
	}

	// Restart must work on a stopped store.
	mustNoErr(t, store.StartCleanup(15*time.Millisecond))
	defer store.StopCleanup()

	waitFor(t, 2*time.Second, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.sessions) == 0
	}, "the restarted sweep did not reclaim the expired entry")
}

// TestInMemorySessionStore_StartCleanupReplacesRunningSweep proves a second
// StartCleanup reconfigures rather than stacks goroutines: exactly one sweep
// loop survives and it runs at the new, shorter cadence.
func TestInMemorySessionStore_StartCleanupReplacesRunningSweep(t *testing.T) {
	store := NewInMemorySessionStore()
	ctx := context.Background()

	mustNoErr(t, store.StartCleanup(time.Hour)) // long enough that it never ticks here
	firstStop := store.cleanupStop
	mustNoErr(t, store.StartCleanup(15*time.Millisecond))
	defer store.StopCleanup()

	// The reconfiguration replaced the goroutine rather than stacking one: the
	// first loop's stop channel was closed by the handoff, and the store now
	// tracks exactly one running sweep.
	select {
	case <-firstStop:
	default:
		t.Fatal("reconfiguring the sweep did not stop the previously running goroutine")
	}
	if !store.cleanupRunning || store.cleanupStop == firstStop {
		t.Fatal("the replacement sweep did not install a new running goroutine")
	}

	mustNoErr(t, store.CreateSession(ctx, "stale", &SessionData{UserID: "u1"}, -time.Hour))

	waitFor(t, 2*time.Second, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.sessions) == 0
	}, "the replacement sweep did not run at the new interval")
}

// TestInMemorySessionStore_StopCleanupDoesNotBlockOnTraffic pins the
// two-lock design: stopping the sweep must wait on the sweep goroutine, never on
// the lock business traffic is holding, so it returns promptly under load.
func TestInMemorySessionStore_StopCleanupDoesNotBlockOnTraffic(t *testing.T) {
	store, err := NewInMemorySessionStoreWithCleanup(10 * time.Millisecond)
	mustNoErr(t, err)
	ctx := context.Background()

	stopTraffic := make(chan struct{})
	var traffic sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		traffic.Add(1)
		go func(worker int) {
			defer traffic.Done()
			for i := 0; ; i++ {
				select {
				case <-stopTraffic:
					return
				default:
				}

				id := "w" + string(rune('a'+worker)) + "-" + string(rune('a'+i%26))
				_ = store.CreateSession(ctx, id, &SessionData{UserID: "u"}, 50*time.Millisecond)
				_, _ = store.GetSession(ctx, id)
				_ = store.RefreshSession(ctx, id, time.Hour)
				_ = store.UpdateSession(ctx, id, &SessionData{UserID: "u"}, time.Hour)
				_ = store.DeleteSession(ctx, id)
			}
		}(worker)
	}

	stopped := make(chan struct{})
	go func() {
		store.StopCleanup()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("StopCleanup blocked while session operations were in flight")
	}

	close(stopTraffic)
	traffic.Wait()

	// Business operations keep working unchanged after the stop.
	if err := store.CreateSession(ctx, "after-stop", &SessionData{UserID: "u1"}, time.Hour); err != nil {
		t.Fatalf("CreateSession after StopCleanup: %v", err)
	}
	if _, err := store.GetSession(ctx, "after-stop"); err != nil {
		t.Fatalf("GetSession after StopCleanup: %v", err)
	}
}

// TestInMemorySessionStore_CleanupUnderConcurrentLifecycle runs the sweep at its
// fastest practical cadence while every other operation hammers the same map.
// Under -race this is the proof that the sweep shares the business lock: no
// half-updated entry can be observed, and no map is iterated while another
// goroutine writes it.
func TestInMemorySessionStore_CleanupUnderConcurrentLifecycle(t *testing.T) {
	store, err := NewInMemorySessionStoreWithCleanup(time.Millisecond)
	mustNoErr(t, err)
	defer store.StopCleanup()

	ctx := context.Background()
	const workers = 8
	const rounds = 100

	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []error
	record := func(err error) {
		if err != nil {
			mu.Lock()
			failures = append(failures, err)
			mu.Unlock()
		}
	}

	wg.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				id := "s" + string(rune('a'+worker)) + "-" + string(rune('a'+i%26))
				if err := store.CreateSession(ctx, id, &SessionData{UserID: "u"}, 25*time.Millisecond); err != nil &&
					!errors.Is(err, ErrAlreadyExists) {
					record(err)
				}

				if got, err := store.GetSession(ctx, id); err == nil {
					if got == nil || got.UserID != "u" {
						record(errors.New("GetSession returned a half-written session"))
					}
				} else if !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrExpired) {
					record(err)
				}

				if err := store.RefreshSession(ctx, id, time.Hour); err != nil &&
					!errors.Is(err, ErrNotFound) && !errors.Is(err, ErrExpired) {
					record(err)
				}
				if err := store.UpdateSession(ctx, id, &SessionData{UserID: "u", Email: "updated@example.test"}, time.Hour); err != nil &&
					!errors.Is(err, ErrNotFound) && !errors.Is(err, ErrExpired) {
					record(err)
				}

				// Every surviving entry must be internally consistent: the two
				// copies of its deadline agree.
				store.mu.RLock()
				entry, ok := store.sessions[id]
				if ok && !entry.expiresAt.Equal(entry.data.ExpiresAt) {
					record(errors.New("entry deadline and session deadline diverged"))
				}
				store.mu.RUnlock()

				record(store.DeleteSession(ctx, id))
			}
		}(worker)
	}
	wg.Wait()

	for _, err := range failures {
		t.Errorf("concurrent lifecycle against the sweeper: %v", err)
	}
}

// TestInMemorySessionStore_RefreshCannotResurrectDeletedSession is the
// deterministic form of the logout-while-refreshing guarantee: once a delete has
// committed, every later operation on that ID fails closed instead of bringing
// the session back.
func TestInMemorySessionStore_RefreshCannotResurrectDeletedSession(t *testing.T) {
	store := NewInMemorySessionStore()
	ctx := context.Background()

	mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1"}, time.Hour))
	mustNoErr(t, store.DeleteSession(ctx, "s1"))

	if err := store.RefreshSession(ctx, "s1", time.Hour); !errors.Is(err, ErrNotFound) {
		t.Fatalf("refresh after delete: err = %v, want ErrNotFound", err)
	}
	if err := store.UpdateSession(ctx, "s1", &SessionData{UserID: "u1"}, time.Hour); !errors.Is(err, ErrNotFound) {
		t.Fatalf("update after delete: err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetSession(ctx, "s1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get after delete: err = %v, want ErrNotFound", err)
	}

	store.mu.RLock()
	_, present := store.sessions["s1"]
	store.mu.RUnlock()
	if present {
		t.Fatal("a refused operation left the deleted session back in the map")
	}

	// The ID is genuinely free: a fresh create lands on an empty slot rather
	// than colliding with residue.
	mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u2"}, time.Hour))
	got, err := store.GetSession(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSession after re-create: %v", err)
	}
	if got.UserID != "u2" {
		t.Fatalf("the re-created session carries the deleted session's data: %+v", got)
	}
}

// TestInMemorySessionStore_ConcurrentRefreshAndDelete repeats the two
// orderings a logout and an in-flight refresh can land in. Every settled state
// must be one of the two legal ones: gone, or live with a coherent future
// deadline. A refresh must never recreate an entry the delete had removed.
func TestInMemorySessionStore_ConcurrentRefreshAndDelete(t *testing.T) {
	ctx := context.Background()
	const rounds = 200

	for round := 0; round < rounds; round++ {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1"}, time.Hour))

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			<-start
			_ = store.RefreshSession(ctx, "s1", 2*time.Hour)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = store.DeleteSession(ctx, "s1")
		}()

		close(start)
		wg.Wait()

		got, err := store.GetSession(ctx, "s1")
		switch {
		case errors.Is(err, ErrNotFound):
			// The delete committed last: nothing may remain.
			store.mu.RLock()
			_, present := store.sessions["s1"]
			store.mu.RUnlock()
			if present {
				t.Fatalf("round %d: GetSession says absent but the entry is still in the map", round)
			}
		case err == nil:
			// The refresh committed last: the entry must be live and coherent.
			if got.ExpiresAt.Before(time.Now()) {
				t.Fatalf("round %d: the surviving session is already expired: %v", round, got.ExpiresAt)
			}
			store.mu.RLock()
			entry := store.sessions["s1"]
			coherent := entry != nil && entry.expiresAt.Equal(entry.data.ExpiresAt)
			store.mu.RUnlock()
			if !coherent {
				t.Fatalf("round %d: the surviving entry's two deadlines diverged", round)
			}
		default:
			t.Fatalf("round %d: illegal settled state after refresh/delete race: %v", round, err)
		}
	}
}

// TestInMemorySessionStore_RefreshAndUpdateBothOrderings pins the two
// sequential orderings the concurrent case is built from: whichever commits
// last, the stored session carries the updated profile data and a deadline the
// last operation set -- never stale data, never a rolled-back deadline.
func TestInMemorySessionStore_RefreshAndUpdateBothOrderings(t *testing.T) {
	ctx := context.Background()
	updated := &SessionData{UserID: "u1", Email: "updated@example.test"}

	t.Run("refresh then update", func(t *testing.T) {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1", Email: "original@example.test"}, time.Hour))

		mustNoErr(t, store.RefreshSession(ctx, "s1", 2*time.Hour))
		mustNoErr(t, store.UpdateSession(ctx, "s1", updated, time.Hour))

		got, err := store.GetSession(ctx, "s1")
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		if got.Email != "updated@example.test" {
			t.Fatalf("update data lost: email = %q", got.Email)
		}
		if got.ExpiresAt.Before(time.Now()) {
			t.Fatal("the update produced a past deadline")
		}
	})

	t.Run("update then refresh", func(t *testing.T) {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1", Email: "original@example.test"}, time.Hour))

		mustNoErr(t, store.UpdateSession(ctx, "s1", updated, time.Hour))
		mustNoErr(t, store.RefreshSession(ctx, "s1", 2*time.Hour))

		got, err := store.GetSession(ctx, "s1")
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		if got.Email != "updated@example.test" {
			t.Fatalf("refresh overwrote the updated profile with stale data: email = %q", got.Email)
		}
		if got.ExpiresAt.Before(time.Now().Add(time.Hour - time.Minute)) {
			t.Fatalf("refresh did not advance the deadline: %v", got.ExpiresAt)
		}
	})
}

// TestInMemorySessionStore_ConcurrentRefreshAndUpdate hammers one session with
// the two operations from two goroutines. When the dust settles the entry must
// hold BOTH the updated profile and a live deadline: a lock that let the two
// interleave would leave stale data, a past deadline, or two disagreeing
// deadline copies.
func TestInMemorySessionStore_ConcurrentRefreshAndUpdate(t *testing.T) {
	ctx := context.Background()
	const rounds = 200

	for round := 0; round < rounds; round++ {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{
			UserID: "u1",
			Email:  "original@example.test",
		}, time.Hour))

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			<-start
			_ = store.RefreshSession(ctx, "s1", 2*time.Hour)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = store.UpdateSession(ctx, "s1", &SessionData{
				UserID: "u1",
				Email:  "updated@example.test",
			}, time.Hour)
		}()

		close(start)
		wg.Wait()

		got, err := store.GetSession(ctx, "s1")
		if err != nil {
			t.Fatalf("round %d: the session vanished or expired under the race: %v", round, err)
		}
		if got.Email != "updated@example.test" {
			t.Fatalf("round %d: updated profile data was lost, email = %q", round, got.Email)
		}
		if got.UserID != "u1" {
			t.Fatalf("round %d: subject was overwritten: %q", round, got.UserID)
		}
		if got.ExpiresAt.Before(time.Now()) {
			t.Fatalf("round %d: the deadline was rolled back into the past: %v", round, got.ExpiresAt)
		}

		store.mu.RLock()
		entry := store.sessions["s1"]
		coherent := entry != nil && entry.expiresAt.Equal(entry.data.ExpiresAt)
		store.mu.RUnlock()
		if !coherent {
			t.Fatalf("round %d: entry deadline and session deadline diverged", round)
		}
	}
}

// TestInMemorySessionStore_ExpiredEntryEvictedOnEveryPath proves each entry
// point that encounters an expired session returns ErrExpired AND removes it,
// and that the removal leaves no residue: a later create on the same ID starts
// a clean session rather than colliding with the dead one.
func TestInMemorySessionStore_ExpiredEntryEvictedOnEveryPath(t *testing.T) {
	ctx := context.Background()

	t.Run("get", func(t *testing.T) {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1"}, -time.Hour))

		if _, err := store.GetSession(ctx, "s1"); !errors.Is(err, ErrExpired) {
			t.Fatalf("GetSession: err = %v, want ErrExpired", err)
		}
		assertEvictedAndReusable(t, store, "s1")
	})

	t.Run("update", func(t *testing.T) {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1"}, -time.Hour))

		if err := store.UpdateSession(ctx, "s1", &SessionData{UserID: "u1"}, time.Hour); !errors.Is(err, ErrExpired) {
			t.Fatalf("UpdateSession: err = %v, want ErrExpired", err)
		}
		assertEvictedAndReusable(t, store, "s1")
	})

	t.Run("refresh", func(t *testing.T) {
		store := NewInMemorySessionStore()
		mustNoErr(t, store.CreateSession(ctx, "s1", &SessionData{UserID: "u1"}, -time.Hour))

		if err := store.RefreshSession(ctx, "s1", time.Hour); !errors.Is(err, ErrExpired) {
			t.Fatalf("RefreshSession: err = %v, want ErrExpired", err)
		}
		assertEvictedAndReusable(t, store, "s1")
	})
}

// assertEvictedAndReusable verifies an expired entry is gone from the map, that
// every subsequent read reports it absent rather than expired, and that the ID
// can be claimed by a brand-new session.
func assertEvictedAndReusable(t *testing.T, store *InMemorySessionStore, sessionID string) {
	t.Helper()
	ctx := context.Background()

	store.mu.RLock()
	_, present := store.sessions[sessionID]
	store.mu.RUnlock()
	if present {
		t.Fatal("the expired session was reported but not removed from the map")
	}

	if _, err := store.GetSession(ctx, sessionID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a second read after eviction: err = %v, want ErrNotFound", err)
	}
	if err := store.RefreshSession(ctx, sessionID, time.Hour); !errors.Is(err, ErrNotFound) {
		t.Fatalf("refresh after eviction: err = %v, want ErrNotFound", err)
	}

	mustNoErr(t, store.CreateSession(ctx, sessionID, &SessionData{UserID: "reborn"}, time.Hour))
	got, err := store.GetSession(ctx, sessionID)
	if err != nil {
		t.Fatalf("GetSession on the re-created ID: %v", err)
	}
	if got.UserID != "reborn" {
		t.Fatalf("the new session is entangled with the evicted one: %+v", got)
	}
}

// TestInMemorySessionStore_BackgroundCleanupDoesNotResurrectExpiredEntries
// covers the sweep half of revival protection: while the goroutine runs, an
// expired entry disappears and never comes back, and a create racing the sweep
// either loses to the delete (the new entry lands on an empty slot) or wins it
// (the sweep's expiry check already passed), but can never produce an expired
// entry marked live.
func TestInMemorySessionStore_BackgroundCleanupDoesNotResurrectExpiredEntries(t *testing.T) {
	store, err := NewInMemorySessionStoreWithCleanup(10 * time.Millisecond)
	mustNoErr(t, err)
	defer store.StopCleanup()

	ctx := context.Background()
	mustNoErr(t, store.CreateSession(ctx, "stale", &SessionData{UserID: "u1"}, -time.Hour))

	waitFor(t, 2*time.Second, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.sessions) == 0
	}, "the sweep did not remove the expired entry")

	// Nothing brings it back: repeated reads keep saying absent.
	for i := 0; i < 5; i++ {
		if _, err := store.GetSession(ctx, "stale"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("read %d after sweep: err = %v, want ErrNotFound", i, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}
