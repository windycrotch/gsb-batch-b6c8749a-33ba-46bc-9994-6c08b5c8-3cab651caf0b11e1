package match_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/ds"
	"github.com/goplease-game/game-server/match"
)

// fakeClock is a clock the test moves by hand, so a ten-minute join code
// lifetime can be played out instantly. The background janitor reads it too,
// hence the atomic storage.
type fakeClock struct {
	nanos atomic.Int64
}

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(time.Now().UnixNano())
	return c
}

func (c *fakeClock) now() time.Time {
	return time.Unix(0, c.nanos.Load())
}

func (c *fakeClock) advance(d time.Duration) {
	c.nanos.Add(int64(d))
}

// roomHarness wires a Matchmaker whose clock, profiles and callbacks the test
// controls, and counts every game the matchmaker starts.
type roomHarness struct {
	mm    *match.Matchmaker
	clock *fakeClock

	mu      sync.Mutex
	started map[ds.ID]*game.Arena // arena ID → arena, one entry per game
}

func newRoomHarness(t *testing.T, profiles profiles) *roomHarness {
	t.Helper()

	h := &roomHarness{clock: newFakeClock(), started: make(map[ds.ID]*game.Arena)}
	h.mm = match.NewWithClock(h.record, profiles.lookup, h.clock.now)
	return h
}

// record is the callback handed to both the host and the joiner. A game calls
// it once per player with the same arena, so key by arena ID to count games.
func (h *roomHarness) record(a *game.Arena, _ int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.started[a.ID] = a
}

func (h *roomHarness) games() []*game.Arena {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]*game.Arena, 0, len(h.started))
	for _, a := range h.started {
		out = append(out, a)
	}

	return out
}

// friendRoomGame reports the single friendly game the harness started, or
// fails if there was not exactly one.
func (h *roomHarness) friendRoomGame(t *testing.T) *game.Arena {
	t.Helper()

	games := h.games()
	if len(games) != 1 {
		t.Fatalf("started %d games, want exactly 1", len(games))
	}
	if !games[0].Friendly {
		t.Fatal("friend room game must be friendly")
	}

	return games[0]
}

func TestFriendRoomConcurrentJoinStartsOneGame(t *testing.T) {
	host := ds.NewID()
	h := newRoomHarness(t, nil)

	code := h.mm.CreateFriendRoom(host, h.record)

	const joiners = 32
	var (
		ok       atomic.Int32
		notFound atomic.Int32
		ready    sync.WaitGroup
		start    = make(chan struct{})
	)
	ready.Add(joiners)
	for range joiners {
		go func() {
			ready.Done()
			<-start

			err := h.mm.JoinFriendRoom(code, ds.NewID(), h.record)
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, match.ErrFriendRoomNotFound):
				notFound.Add(1)
			default:
				t.Errorf("unexpected join error: %v", err)
			}
		}()
	}
	ready.Wait()
	close(start)

	// Wait for all goroutines: each one returns from JoinFriendRoom before
	// the assertion below, and a successful join also records the game.
	waitFor(t, func() bool { return int(ok.Load())+int(notFound.Load()) == joiners })
	waitFor(t, func() bool { return len(h.games()) == 1 && ok.Load() == 1 })

	if got := ok.Load(); got != 1 {
		t.Errorf("%d joins succeeded, want 1", got)
	}
	if got := notFound.Load(); got != joiners-1 {
		t.Errorf("%d joins reported not found, want %d", got, joiners-1)
	}
	h.friendRoomGame(t)
}

// A joiner that submits twice must only ever produce one game.
func TestFriendRoomRepeatedJoinStartsOneGame(t *testing.T) {
	host, joiner := ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	code := h.mm.CreateFriendRoom(host, h.record)

	if err := h.mm.JoinFriendRoom(code, joiner, h.record); err != nil {
		t.Fatalf("first join: %v", err)
	}
	if err := h.mm.JoinFriendRoom(code, joiner, h.record); !errors.Is(err, match.ErrFriendRoomNotFound) {
		t.Fatalf("second join: err = %v, want ErrFriendRoomNotFound", err)
	}

	waitFor(t, func() bool { return len(h.games()) == 1 })
	h.friendRoomGame(t)
}

// A failed same-user join must leave the room open for someone else, no
// matter how often the owner keeps trying.
func TestFriendRoomSameUserFailureKeepsRoomJoinable(t *testing.T) {
	alice := match.Profile{UserID: ds.NewID(), Username: "alice"}
	hostConn, otherConn, friend := ds.NewID(), ds.NewID(), ds.NewID()
	h := newRoomHarness(t, profiles{hostConn: alice, otherConn: alice})

	code := h.mm.CreateFriendRoom(hostConn, h.record)

	for i := range 3 {
		if err := h.mm.JoinFriendRoom(code, otherConn, h.record); !errors.Is(err, match.ErrSameUser) {
			t.Fatalf("same-user join %d: err = %v, want ErrSameUser", i, err)
		}
	}
	// Joining with the owner's own connection is also refused.
	if err := h.mm.JoinFriendRoom(code, hostConn, h.record); !errors.Is(err, match.ErrSameUser) {
		t.Fatalf("owner join: err = %v, want ErrSameUser", err)
	}
	if len(h.games()) != 0 {
		t.Fatal("refused joins must not start a game")
	}

	if err := h.mm.JoinFriendRoom(code, friend, h.record); err != nil {
		t.Fatalf("room must stay joinable: %v", err)
	}
	waitFor(t, func() bool { return len(h.games()) == 1 })
	h.friendRoomGame(t)
}

// The room owner's identity is captured at creation, so it still holds after
// the owner's connection is gone.
func TestFriendRoomRejectsSameUserAfterOwnerDisconnects(t *testing.T) {
	alice := match.Profile{UserID: ds.NewID(), Username: "alice"}
	hostConn, otherConn := ds.NewID(), ds.NewID()

	var connected sync.Map // ds.ID → struct{}
	connected.Store(hostConn, struct{}{})
	connected.Store(otherConn, struct{}{})
	lookup := func(id ds.ID) (match.Profile, bool) {
		if _, ok := connected.Load(id); !ok {
			return match.Profile{}, false
		}
		return alice, true
	}

	h := &roomHarness{clock: newFakeClock()}
	h.mm = match.NewWithClock(h.record, lookup, h.clock.now)

	code := h.mm.CreateFriendRoom(hostConn, h.record)
	connected.Delete(hostConn)

	if err := h.mm.JoinFriendRoom(code, otherConn, h.record); !errors.Is(err, match.ErrSameUser) {
		t.Fatalf("err = %v, want ErrSameUser", err)
	}
}

func TestFriendRoomExpiresAfterTimeout(t *testing.T) {
	host, joiner := ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	code := h.mm.CreateFriendRoom(host, h.record)
	h.clock.advance(match.FriendRoomTimeout)

	if err := h.mm.JoinFriendRoom(code, joiner, h.record); !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("err = %v, want ErrFriendRoomExpired", err)
	}
	if len(h.games()) != 0 {
		t.Fatal("an expired code must not start a game")
	}

	// The code keeps answering "expired" even after the owner leaves.
	if err := h.mm.JoinFriendRoom(code, ds.NewID(), h.record); !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("second join: err = %v, want ErrFriendRoomExpired", err)
	}
}

// A code still works just before the deadline; only at the deadline does it
// start answering "expired".
func TestFriendRoomExpiryBoundary(t *testing.T) {
	host, joiner := ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	code := h.mm.CreateFriendRoom(host, h.record)
	h.clock.advance(match.FriendRoomTimeout - time.Second)

	if err := h.mm.JoinFriendRoom(code, joiner, h.record); err != nil {
		t.Fatalf("join just before expiry: %v", err)
	}
}

func TestCancelledFriendRoomCodeIsDead(t *testing.T) {
	host, joiner, late := ds.NewID(), ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	oldCode := h.mm.CreateFriendRoom(host, h.record)
	h.mm.CancelFriendRoom(host)

	if err := h.mm.JoinFriendRoom(oldCode, joiner, h.record); !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("join after cancel: err = %v, want ErrFriendRoomExpired", err)
	}
	if len(h.games()) != 0 {
		t.Fatal("a cancelled code must not start a game")
	}

	// The host asks for a new room and gets a working code.
	newCode := h.mm.CreateFriendRoom(host, h.record)
	if newCode == oldCode {
		t.Fatalf("new room reused the cancelled code %q", oldCode)
	}
	if err := h.mm.JoinFriendRoom(newCode, joiner, h.record); err != nil {
		t.Fatalf("join new room: %v", err)
	}
	waitFor(t, func() bool { return len(h.games()) == 1 })
	h.friendRoomGame(t)

	// The old code stays dead even now.
	if err := h.mm.JoinFriendRoom(oldCode, late, h.record); !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("old code: err = %v, want ErrFriendRoomExpired", err)
	}
}

// Making a new room retires the host's previous room: a second code would
// otherwise stay joinable behind the host's back.
func TestNewFriendRoomRetiresPreviousRoom(t *testing.T) {
	host, joiner := ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	first := h.mm.CreateFriendRoom(host, h.record)
	second := h.mm.CreateFriendRoom(host, h.record)

	if first == second {
		t.Fatal("two rooms got the same code")
	}
	if err := h.mm.JoinFriendRoom(first, joiner, h.record); !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("old room: err = %v, want ErrFriendRoomExpired", err)
	}
	if err := h.mm.JoinFriendRoom(second, joiner, h.record); err != nil {
		t.Fatalf("new room: %v", err)
	}
	waitFor(t, func() bool { return len(h.games()) == 1 })
	h.friendRoomGame(t)
}

// A cancelled room must not take up resources: it is gone at once, the host
// can make a new room, and only the small tombstone lingers, then fades.
func TestCancelReleasesTheRoom(t *testing.T) {
	host, joiner := ds.NewID(), ds.NewID()
	h := newRoomHarness(t, nil)

	// Repeated cancelling must be harmless.
	h.mm.CancelFriendRoom(host)
	h.mm.CancelFriendRoom(host)

	code := h.mm.CreateFriendRoom(host, h.record)
	h.mm.CancelFriendRoom(host)

	// Advancing past the dead-code retention must let codes be recycled and
	// the tombstone be forgotten: the old code then reports "not found".
	h.clock.advance(match.FriendRoomTimeout + time.Second)

	if err := h.mm.JoinFriendRoom(code, joiner, h.record); !errors.Is(err, match.ErrFriendRoomNotFound) {
		t.Fatalf("old code after retention: err = %v, want ErrFriendRoomNotFound", err)
	}
}

// Expiry cleanup and joins run on different goroutines. Here a code is pushed
// past its deadline while joiners and the background janitor act on it at the
// same time: the code must start at most one game, answer the losers with a
// proper error, and never leave anything stuck.
func TestExpiryRacingWithJoinStaysConsistent(t *testing.T) {
	host := ds.NewID()
	h := newRoomHarness(t, nil)

	const rounds = 10
	wantedGames := 0
	for round := range rounds {
		code := h.mm.CreateFriendRoom(host, h.record)

		var (
			ready sync.WaitGroup
			start = make(chan struct{})
			ok    atomic.Int32
			wg    sync.WaitGroup
		)
		const joiners = 8
		ready.Add(joiners)
		wg.Add(joiners)
		for range joiners {
			go func() {
				defer wg.Done()
				ready.Done()
				<-start

				switch err := h.mm.JoinFriendRoom(code, ds.NewID(), h.record); {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, match.ErrFriendRoomExpired),
					errors.Is(err, match.ErrFriendRoomNotFound):
				default:
					t.Errorf("round %d: unexpected join error: %v", round, err)
				}
			}()
		}

		ready.Wait()
		// Push the code past its deadline at the same moment the joiners go.
		h.clock.advance(match.FriendRoomTimeout)
		close(start)
		wg.Wait()

		if got := ok.Load(); got > 1 {
			t.Fatalf("round %d: %d joins started a game on one code", round, got)
		}
		wantedGames += int(ok.Load())
		if got := len(h.games()); got != wantedGames {
			t.Fatalf("round %d: %d games started, want %d", round, got, wantedGames)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}

	t.Fatal("condition was not met in time")
}
