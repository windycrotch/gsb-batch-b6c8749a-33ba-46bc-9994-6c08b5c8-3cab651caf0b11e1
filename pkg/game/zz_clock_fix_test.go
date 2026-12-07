package game

import (
	"sync"
	"testing"
	"time"

	"github.com/sauerbraten/waiter/pkg/protocol/nmc"
	"github.com/sauerbraten/waiter/pkg/protocol/playerstate"
)

// zzClockRecordingServer is a minimal game.Server that records every broadcast.
type zzClockRecordingServer struct {
	mu          sync.Mutex
	broadcasts  []zzRecordedBroadcast
	intermisses []uint64 // epochs reported via IntermissionFor
	plainInterm int
}

type zzRecordedBroadcast struct {
	typ  nmc.ID
	args []any
}

func (r *zzClockRecordingServer) GameDuration() time.Duration { return time.Hour }

func (r *zzClockRecordingServer) Broadcast(typ nmc.ID, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := make([]any, len(args))
	copy(cp, args)
	r.broadcasts = append(r.broadcasts, zzRecordedBroadcast{typ: typ, args: cp})
}

func (r *zzClockRecordingServer) Intermission() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.plainInterm++
}

func (r *zzClockRecordingServer) IntermissionFor(epoch uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.intermisses = append(r.intermisses, epoch)
}

func (r *zzClockRecordingServer) ForEachPlayer(func(*Player)) {}

func (r *zzClockRecordingServer) UniqueName(*Player) string { return "tester" }

func (r *zzClockRecordingServer) NumberOfPlayers() int { return 1 }

func broadcastInt32(v any) (int32, bool) {
	switch n := v.(type) {
	case int32:
		return n, true
	case int:
		return int32(n), true
	default:
		return 0, false
	}
}

func (r *zzClockRecordingServer) pauseToggles() (pauses, resumes int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, b := range r.broadcasts {
		if b.typ != nmc.PauseGame || len(b.args) < 1 {
			continue
		}
		if toggle, ok := broadcastInt32(b.args[0]); ok {
			if toggle == 1 {
				pauses++
			} else if toggle == 0 {
				resumes++
			}
		}
	}
	return pauses, resumes
}

func (r *zzClockRecordingServer) messagesContain(want string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, b := range r.broadcasts {
		if b.typ != nmc.ServerMessage {
			continue
		}
		if msg, ok := b.args[0].(string); ok && msg == want {
			return true
		}
	}
	return false
}

func (r *zzClockRecordingServer) waitForPauseResumes(t *testing.T, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, resumes := r.pauseToggles()
		if resumes >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d PauseGame resume broadcasts", want)
}

// A3/A8: a player leaving (or going to spectate) during the resume countdown
// cancels the countdown and the game stays paused; no PauseGame 0 may ever be
// emitted by the superseded countdown.
func TestZZCompetitiveLeaveCancelsResumeCountdown(t *testing.T) {
	srv := &zzClockRecordingServer{}
	clock := NewCompetitiveClock(srv, NewFFA(srv))
	clock.SetMatchEpoch(1)
	clock.Start()

	clock.Pause(nil) // admin pauses: one PauseGame 1
	if p, r := srv.pauseToggles(); p != 1 || r != 0 {
		t.Fatalf("after Pause: pause toggles=%d resume toggles=%d, want 1/0", p, r)
	}

	clock.Resume(nil) // start the full countdown
	if !srv.messagesContain("resuming game in 3") {
		t.Fatal("expected 'resuming game in 3' announcement")
	}

	// A player leaves shortly into the countdown.
	leaver := NewPlayer(1)
	leaver.State = playerstate.Dead
	time.Sleep(250 * time.Millisecond)
	clock.Leave(&leaver)

	if !srv.messagesContain("resuming aborted") {
		t.Fatal("expected 'resuming aborted' after leave during countdown")
	}
	if !clock.Paused() {
		t.Fatal("clock must remain paused after the countdown was cancelled")
	}

	// Wait well past the original countdown's final tick (3*650ms).
	time.Sleep(2600 * time.Millisecond)

	pauses, resumes := srv.pauseToggles()
	if pauses != 1 {
		t.Errorf("expected exactly one PauseGame 1 broadcast, got %d", pauses)
	}
	if resumes != 0 {
		t.Errorf("expected no PauseGame 0 broadcast after cancelled countdown, got %d", resumes)
	}
	if !clock.Paused() {
		t.Error("clock must still be paused")
	}
}

// A4: after a cancelled countdown, a fresh resume request runs the complete
// countdown and emits exactly one resume (PauseGame 0) and clears the pause.
func TestZZCompetitiveResumeAfterAbortRunsFullCountdown(t *testing.T) {
	srv := &zzClockRecordingServer{}
	clock := NewCompetitiveClock(srv, NewFFA(srv))
	clock.SetMatchEpoch(2)
	clock.Start()

	clock.Pause(nil)
	clock.Resume(nil)
	time.Sleep(200 * time.Millisecond)
	clock.Pause(nil) // cancels the first countdown (e.g. a leave triggered Pause)
	if !srv.messagesContain("resuming aborted") {
		t.Fatal("expected first countdown to be aborted")
	}

	// Conditions are met again: request resume anew.
	clock.Resume(nil)
	srv.waitForPauseResumes(t, 1, 3*time.Second)

	time.Sleep(150 * time.Millisecond) // let any stray late callback land
	pauses, resumes := srv.pauseToggles()
	if pauses != 1 {
		t.Errorf("expected exactly one PauseGame 1, got %d", pauses)
	}
	if resumes != 1 {
		t.Errorf("expected exactly one PauseGame 0 after the full countdown, got %d", resumes)
	}
	if clock.Paused() {
		t.Error("clock should be running after the completed countdown")
	}

	// A further duplicate resume while running must not emit anything new.
	clock.Resume(nil)
	time.Sleep(300 * time.Millisecond)
	if _, resumes := srv.pauseToggles(); resumes != 1 {
		t.Errorf("duplicate resume while running changed resume count to %d", resumes)
	}
}

// Stop (map change / empty reset) must cancel a pending countdown silently and
// no stale resume may fire afterwards.
func TestZZCompetitiveStopCancelsCountdown(t *testing.T) {
	srv := &zzClockRecordingServer{}
	clock := NewCompetitiveClock(srv, NewFFA(srv))
	clock.Start()

	clock.Pause(nil)
	clock.Resume(nil)
	time.Sleep(100 * time.Millisecond)
	clock.Stop()

	time.Sleep(2400 * time.Millisecond)
	pauses, resumes := srv.pauseToggles()
	if pauses != 1 {
		t.Errorf("expected one PauseGame 1 before stop, got %d", pauses)
	}
	if resumes != 0 {
		t.Errorf("expected no PauseGame 0 after Stop, got %d", resumes)
	}
	if srv.messagesContain("resuming aborted") {
		t.Error("teardown Stop must not broadcast 'resuming aborted' (old-match residue)")
	}
}

// The duration expiry forwards the clock's match epoch to the server.
func TestZZCasualExpiryForwardsEpoch(t *testing.T) {
	srv := &zzClockRecordingServer{}
	clock := NewCasualClock(srv, NewFFA(srv))
	clock.SetMatchEpoch(42)
	clock.Start()
	clock.SetTimeLeft(40 * time.Millisecond)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		got := len(srv.intermisses)
		srv.mu.Unlock()
		if got > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.intermisses) != 1 || srv.intermisses[0] != 42 {
		t.Fatalf("expected one IntermissionFor(42), got %v (plain=%d)", srv.intermisses, srv.plainInterm)
	}
}
