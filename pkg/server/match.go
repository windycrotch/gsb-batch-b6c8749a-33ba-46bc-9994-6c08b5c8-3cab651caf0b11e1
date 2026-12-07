package server

import (
	"fmt"
	"log"
	"time"

	mprotocol "github.com/sauerbraten/maitred/v2/pkg/protocol"

	"github.com/sauerbraten/waiter/pkg/game"
	"github.com/sauerbraten/waiter/pkg/protocol/gamemode"
	"github.com/sauerbraten/waiter/pkg/protocol/nmc"
)

// MatchPhase is the single authoritative phase of the current match.
//
// The three phases are mutually exclusive. Every timer created for a match is
// bound to the match epoch it was created in; once StartGame begins a newer
// match, callbacks from the previous epoch are void and can no longer change
// the map, mode or pause state.
type MatchPhase int32

const (
	// MatchPlaying is the phase in which the match clock runs. The clock may
	// temporarily be paused (manual pause, competitive leave pause or the
	// spawn-loading wait); Phase() reports MatchPaused in that case.
	MatchPlaying MatchPhase = iota
	// MatchPaused is the phase in which the match clock is paused, including
	// the window while a resume countdown is running.
	MatchPaused
	// MatchIntermission is the phase after the match ended (timer expiry,
	// forced intermission or a mode limit) and before the pending map change.
	MatchIntermission
)

func (p MatchPhase) String() string {
	switch p {
	case MatchPlaying:
		return "playing"
	case MatchPaused:
		return "paused"
	case MatchIntermission:
		return "intermission"
	default:
		return fmt.Sprintf("unknown(%d)", int32(p))
	}
}

// defaultIntermissionWait is the fixed delay between entering intermission and
// starting the next map. Tests may shorten it via intermissionDelay.
const defaultIntermissionWait = 10 * time.Second

// Phase returns the authoritative phase of the current match. The
// intermission latch wins over the clock's pause bit (a stopped clock can
// retain its internal paused state); otherwise the phase follows the clock.
func (s *Server) Phase() MatchPhase {
	s.matchMu.Lock()
	phase := s.matchPhase
	s.matchMu.Unlock()

	if phase == MatchIntermission {
		return MatchIntermission
	}
	if s.Clock != nil && s.Clock.Paused() {
		return MatchPaused
	}
	return MatchPlaying
}

// MatchEpoch returns the generation of the current match. It increments on
// every StartGame; deferred callbacks bound to older epochs must no-op.
func (s *Server) MatchEpoch() uint64 {
	s.matchMu.Lock()
	defer s.matchMu.Unlock()
	return s.matchEpoch
}

func (s *Server) intermissionWaitDuration() time.Duration {
	s.matchMu.Lock()
	defer s.matchMu.Unlock()
	return s.intermissionWaitDurationLocked()
}

// intermissionWaitDurationLocked returns the configured wait; the caller must
// hold matchMu.
func (s *Server) intermissionWaitDurationLocked() time.Duration {
	if s.intermissionDelay <= 0 {
		return defaultIntermissionWait
	}
	return s.intermissionDelay
}

// ForceIntermission implements the #settime 0 entry point: it announces the
// forced intermission and converges the server into the intermission phase
// immediately. The previous implementation armed a one-second clock timer
// whose expiry raced the explicit force and the subsequent map change; the
// lifecycle transition below is the single authoritative path.
func (s *Server) ForceIntermission(c *Client) {
	if c != nil {
		s.Clients.Broadcast(nmc.ServerMessage, fmt.Sprintf("%s forced intermission", s.Clients.UniqueName(c)))
	} else {
		s.Clients.Broadcast(nmc.ServerMessage, "forced intermission")
	}
	s.Broadcast(nmc.ForceIntermission)
	s.Intermission()
}

// Intermission ends the current match and arms the single pending map change.
// It is the entry point used by the current match's own events (the game
// clock's duration expiry and mode events such as a capture limit), so it is
// treated as belonging to the current epoch.
func (s *Server) Intermission() {
	s.enterIntermission(0, false)
}

// IntermissionFor is the epoch-bound variant called by a game clock whose
// duration timer expired while that clock belonged to epoch. A call from a
// superseded match is ignored.
//
// The game package's Server interface is intentionally unchanged; clocks
// discover this method via the optional interface below.
func (s *Server) IntermissionFor(epoch uint64) {
	s.enterIntermission(epoch, true)
}

func (s *Server) enterIntermission(callerEpoch uint64, epochBound bool) {
	s.matchMu.Lock()
	if epochBound && callerEpoch != s.matchEpoch {
		current := s.matchEpoch
		s.matchMu.Unlock()
		log.Printf("ignoring intermission from superseded match epoch %d (current %d)", callerEpoch, current)
		return
	}
	// Duplicate triggers (a second capture-limit event, another #settime 0,
	// or a repeated timer end while the intermission wait is running)
	// converge on the one pending map change instead of arming a second
	// timer that would fire after the new match started.
	if s.matchPhase == MatchIntermission {
		s.matchMu.Unlock()
		log.Println("intermission already pending; ignoring duplicate intermission trigger")
		return
	}

	epoch := s.matchEpoch
	clock := s.Clock
	nextMap := s.MapRotation.NextMap(s.GameMode, s.GameMode, s.Map)
	modeID := s.GameMode.ID()
	wait := s.intermissionWaitDurationLocked()
	started := time.Now()

	s.matchPhase = MatchIntermission
	s.intermissionNextMap = nextMap
	s.intermissionMode = modeID
	s.intermissionStarted = started

	// The timer is bound to this epoch; startGameGuarded rejects it once a
	// newer match has superseded the intermission (even if time.Timer.Stop
	// lost the race with an already-running callback).
	timer := time.AfterFunc(wait, func() {
		s.startGameGuarded(s.StartMode(modeID), nextMap, epoch, true)
	})
	s.PendingMapChange = timer
	s.matchMu.Unlock()

	// End the previous match's clock: broadcasts TimeLeft 0, stops the game
	// duration timer, the competitive pause/resume countdown and any
	// mode-owned timers (flags, pickups).
	if clock != nil {
		clock.Stop()
	}

	// Announce the next map only while this intermission is still the
	// authoritative phase; a map change that won the race suppresses the
	// stale announcement so no "next up" from a voided match reaches clients.
	if s.Phase() == MatchIntermission && s.MatchEpoch() == epoch {
		s.Clients.Broadcast(nmc.ServerMessage, "next up: "+nextMap)
	}

	if s.StatsServer != nil && s.ReportStats && s.NumClients() > 0 {
		if s.StatsServer.HasExtension(mprotocol.SuccStats) {
			s.ReportEndgameStats()
		}
	}
}

// StartGame starts a new match with the given mode and map. It is the single
// funnel for every map change: the intermission timer advance, an admin forced
// map (nmc.VoteMap / future map commands) and the empty-server reset.
func (s *Server) StartGame(mode game.Mode, mapname string) {
	s.startGameGuarded(mode, mapname, 0, false)
}

// startGameGuarded performs the authoritative transition. When epochBound is
// true the call comes from a deferred intermission callback bound to epoch;
// it is a no-op if a newer match has already started.
//
// Every transition first invalidates the previous generation — the pending
// intermission timer and the old clock (including its pause/resume countdown)
// are stopped and their callbacks are epoch-guarded — before the new mode and
// clock are installed and announced.
func (s *Server) startGameGuarded(mode game.Mode, mapname string, epoch uint64, epochBound bool) {
	s.matchMu.Lock()
	if epochBound && epoch != s.matchEpoch {
		current := s.matchEpoch
		s.matchMu.Unlock()
		log.Printf("ignoring stale map change from match epoch %d (current %d)", epoch, current)
		return
	}

	// Close the previous generation.
	s.matchEpoch++
	newEpoch := s.matchEpoch

	if s.PendingMapChange != nil {
		s.PendingMapChange.Stop()
		s.PendingMapChange = nil
	}
	oldClock := s.Clock

	s.matchPhase = MatchPlaying
	s.intermissionNextMap = ""
	s.intermissionMode = 0
	s.intermissionStarted = time.Time{}
	s.matchMu.Unlock()

	// Tear down the previous clock outside the lifecycle lock. Stop()
	// cancels the game-duration timer, any pending resume countdown and
	// mode-owned timers; generation guards inside the clock make callbacks
	// that were already in flight unable to resume the discarded clock.
	if oldClock != nil {
		oldClock.Stop()
	}

	if mapname == "" {
		mapname = s.MapRotation.NextMap(mode, s.GameMode, s.Map)
	}

	s.Map = mapname
	s.GameMode = mode

	if teamedMode, ok := s.GameMode.(game.TeamMode); ok {
		s.ForEachPlayer(teamedMode.Join)
	}

	if s.CompetitiveMode {
		s.Clock = game.NewCompetitiveClock(s, s.GameMode)
	} else {
		s.Clock = game.NewCasualClock(s, s.GameMode)
	}
	if epochAware, ok := s.Clock.(interface{ SetMatchEpoch(uint64) }); ok {
		epochAware.SetMatchEpoch(newEpoch)
	}

	s.Broadcast(nmc.MapChange, s.Map, s.GameMode.ID(), s.GameMode.NeedsMapInfo())
	s.Clock.Start()
	s.MapChange()

	s.Clients.Broadcast(nmc.ServerMessage, s.MessageOfTheDay)
}

// welcomeState returns the authoritative map, mode, time-left and pause marker
// a newly joining or re-joining client must receive in its Welcome packet.
//
// During intermission the values describe the PENDING match (the map and mode
// the server is about to load and the remaining intermission wait), never the
// voided previous match's map/mode/timer. In the other phases they come from
// the live match and clock.
func (s *Server) welcomeState() (mapname string, modeID gamemode.ID, needsMapInfo bool, timeLeft time.Duration, paused bool) {
	s.matchMu.Lock()
	if s.matchPhase == MatchIntermission {
		mapname = s.intermissionNextMap
		modeID = s.intermissionMode
		started := s.intermissionStarted
		wait := s.intermissionDelay
		s.matchMu.Unlock()

		if wait <= 0 {
			wait = defaultIntermissionWait
		}
		remaining := time.Until(started.Add(wait))
		if remaining < 0 {
			remaining = 0
		}
		// A fresh upcoming match will exchange map/flag info after load.
		return mapname, modeID, true, remaining, false
	}
	s.matchMu.Unlock()

	mapname = s.Map
	modeID = s.GameMode.ID()
	needsMapInfo = s.GameMode.NeedsMapInfo()
	timeLeft = s.Clock.TimeLeft()
	paused = s.Clock.Paused()
	return
}
