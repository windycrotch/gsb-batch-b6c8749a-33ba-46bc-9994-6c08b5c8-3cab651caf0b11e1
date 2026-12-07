package game

import (
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/sauerbraten/timer"
	"github.com/sauerbraten/waiter/pkg/protocol/nmc"
	"github.com/sauerbraten/waiter/pkg/protocol/playerstate"
)

// implemented by modes with modes with either flags or pickups
type hasTimers interface {
	// Start() // flags/pickups "auto-start" once they are received from a client
	Pause()
	Resume()
	Stop()
	CleanUp()
}

var (
	_ hasTimers = &flagMode{}
	_ hasTimers = &handlesPickups{}
)

// epochIntermissionServer is optionally implemented by the server owning the
// clock. It lets a duration expiry report the match epoch the clock was
// created for, so a callback from a discarded clock can be rejected.
type epochIntermissionServer interface {
	IntermissionFor(epoch uint64)
}

type casualClock struct {
	s Server
	t *timer.Timer
	m hasTimers

	// lifecycleMu guards epoch and active.
	lifecycleMu sync.Mutex
	epoch       uint64
	active      bool // false after Stop or after the duration timer expired
}

func NewCasualClock(s Server, m Mode) *casualClock {
	timedMode, _ := m.(hasTimers) // nil if mode has no timers
	c := &casualClock{
		s:      s,
		m:      timedMode,
		active: true,
	}
	c.t = timer.AfterFunc(s.GameDuration(), c.onDurationExpired)
	return c
}

// SetMatchEpoch binds the clock to the authoritative match generation.
func (c *casualClock) SetMatchEpoch(epoch uint64) {
	c.lifecycleMu.Lock()
	c.epoch = epoch
	c.lifecycleMu.Unlock()
}

// onDurationExpired runs in the timer's own goroutine when the match duration
// elapses. It forwards to the server only while this clock is the active one;
// the server applies the same epoch guard before entering intermission.
func (c *casualClock) onDurationExpired() {
	c.lifecycleMu.Lock()
	if !c.active {
		c.lifecycleMu.Unlock()
		return
	}
	c.active = false
	epoch := c.epoch
	c.lifecycleMu.Unlock()

	if es, ok := c.s.(epochIntermissionServer); ok {
		es.IntermissionFor(epoch)
	} else {
		c.s.Intermission()
	}
}

func (c *casualClock) Start() {
	c.t.Start()
	log.Println("started game timer, time left:", c.t.TimeLeft())
	c.s.Broadcast(nmc.TimeLeft, int32(c.t.TimeLeft()/time.Second))
}

func (c *casualClock) Pause(p *Player) {
	if c.t.Paused() {
		return
	}
	cn := -1
	if p != nil {
		cn = int(p.CN)
	}
	c.s.Broadcast(nmc.PauseGame, 1, cn)
	c.t.Pause()
	if c.m != nil {
		c.m.Pause()
	}
}

func (c *casualClock) Paused() bool {
	return c.t.Paused()
}

func (c *casualClock) Resume(p *Player) {
	if !c.t.Paused() {
		return
	}
	cn := -1
	if p != nil {
		cn = int(p.CN)
	}
	c.s.Broadcast(nmc.PauseGame, 0, cn)
	c.t.Start()
	if c.m != nil {
		c.m.Resume()
	}
}

func (*casualClock) Join(*Player)      {}
func (*casualClock) Spawned(p *Player) {}
func (*casualClock) Leave(*Player)     {}

func (c *casualClock) Stop() {
	c.lifecycleMu.Lock()
	c.active = false
	c.lifecycleMu.Unlock()

	c.s.Broadcast(nmc.TimeLeft, 0)
	log.Println("stopping game timer, time left:", c.t.TimeLeft())
	c.t.Stop()
	if c.m != nil {
		c.m.Stop()
	}
}

func (c *casualClock) Ended() bool {
	return c.t.TimeLeft() <= 0
}

func (c *casualClock) TimeLeft() time.Duration {
	return c.t.TimeLeft()
}

func (c *casualClock) SetTimeLeft(d time.Duration) {
	log.Println("setting game timer to", d)
	if !c.t.SetTimeLeft(d) {
		log.Println("game timer had already expired")
	}
	c.s.Broadcast(nmc.TimeLeft, int32(d/time.Second))
}

type competitiveClock struct {
	*casualClock

	// resumeMu guards resumeGeneration and pendingResume. Every countdown
	// callback captures the generation it was started with and no-ops once
	// the countdown was cancelled, superseded or the clock stopped.
	resumeMu         sync.Mutex
	resumeGeneration uint64
	pendingResume    []*time.Timer

	waitingForSpawns bool
	pendingSpawns    *sync.WaitGroup
}

func NewCompetitiveClock(s Server, m Mode) *competitiveClock {
	return &competitiveClock{
		casualClock:   NewCasualClock(s, m),
		pendingSpawns: new(sync.WaitGroup),
	}
}

func (c *competitiveClock) Start() {
	c.casualClock.Start()
	c.waitingForSpawns = false
	c.s.ForEachPlayer(func(p *Player) {
		if p.State != playerstate.Spectator {
			c.pendingSpawns.Add(1)
			c.waitingForSpawns = true
		}
	})
	if c.waitingForSpawns {
		c.s.Broadcast(nmc.ServerMessage, "waiting for all players to load the map")
		c.Pause(nil)
		go func() {
			c.pendingSpawns.Wait()
			c.waitingForSpawns = false
			c.s.Broadcast(nmc.ServerMessage, "all players spawned, starting game")
			c.Resume(nil)
		}()
	}
}

func (c *competitiveClock) Join(p *Player) {
	if p.State != playerstate.Spectator && c.waitingForSpawns {
		c.pendingSpawns.Add(1)
	}
}

func (c *competitiveClock) Spawned(p *Player) {
	c.pendingSpawns.Done()
}

// Pause pauses the game. If a resume countdown is in progress, the countdown
// is cancelled and the game remains paused (the pause broadcast was already
// sent when the pause took effect, so no duplicate PauseGame 1 is emitted).
func (c *competitiveClock) Pause(p *Player) {
	if c.cancelResumeActions(true) {
		// A resume countdown was running: it is now aborted and the clock
		// stays in its paused state.
		return
	}
	if !c.Paused() {
		c.casualClock.Pause(p)
	}
}

// Resume starts the full three-stage resume countdown. A duplicate request
// while a countdown is already running is ignored; a request after a
// cancellation starts a brand-new, complete countdown.
func (c *competitiveClock) Resume(p *Player) {
	c.resumeMu.Lock()
	pending := len(c.pendingResume) > 0
	c.resumeMu.Unlock()
	if pending {
		return
	}
	if !c.Paused() {
		return
	}

	c.beginResumeCountdown(p)
}

func (c *competitiveClock) beginResumeCountdown(p *Player) {
	c.resumeMu.Lock()
	if len(c.pendingResume) > 0 {
		c.resumeMu.Unlock()
		return
	}
	c.resumeGeneration++
	gen := c.resumeGeneration
	c.pendingResume = []*time.Timer{
		time.AfterFunc(1*650*time.Millisecond, func() { c.resumeTick(gen, "... 2") }),
		time.AfterFunc(2*650*time.Millisecond, func() { c.resumeTick(gen, "... 1") }),
		time.AfterFunc(3*650*time.Millisecond, func() { c.completeResume(gen, p) }),
	}
	c.resumeMu.Unlock()

	if p != nil {
		c.s.Broadcast(nmc.ServerMessage, fmt.Sprintf("%s wants to resume the game", c.s.UniqueName(p)))
	}
	c.s.Broadcast(nmc.ServerMessage, "resuming game in 3")
}

func (c *competitiveClock) resumeTick(gen uint64, message string) {
	c.resumeMu.Lock()
	currentGen := c.resumeGeneration
	active := len(c.pendingResume) > 0
	c.resumeMu.Unlock()

	if gen != currentGen || !active {
		return // countdown was cancelled, superseded or stopped
	}
	c.s.Broadcast(nmc.ServerMessage, message)
}

// completeResume is the final countdown action. It claims the countdown under
// the lock and only then resumes the underlying clock; a racing cancellation
// or Stop either stops this timer before it runs or makes the generation check
// fail, so the paused state can never be cleared by a stale countdown.
func (c *competitiveClock) completeResume(gen uint64, p *Player) {
	c.resumeMu.Lock()
	if gen != c.resumeGeneration || len(c.pendingResume) == 0 {
		c.resumeMu.Unlock()
		return
	}
	c.pendingResume = nil
	c.resumeMu.Unlock()

	if !c.casualClock.Paused() {
		return // a concurrent pause/stop already changed the clock state
	}
	c.casualClock.Resume(p)
}

// cancelResumeActions stops every timer of a running resume countdown and
// invalidates its generation so callbacks already queued cannot act. When
// announce is true the cancellation is broadcast ("resuming aborted"), which
// is the observable result of a leave/spectate during the countdown; teardown
// via Stop uses announce=false so a discarded match emits no stale message.
func (c *competitiveClock) cancelResumeActions(announce bool) bool {
	c.resumeMu.Lock()
	actions := c.pendingResume
	if len(actions) == 0 {
		c.resumeMu.Unlock()
		return false
	}
	c.pendingResume = nil
	c.resumeGeneration++
	c.resumeMu.Unlock()

	for _, action := range actions {
		if action != nil {
			action.Stop()
		}
	}
	if announce {
		c.s.Broadcast(nmc.ServerMessage, "resuming aborted")
	}
	return true
}

func (c *competitiveClock) Leave(p *Player) {
	if p.State != playerstate.Spectator && !c.Ended() {
		c.s.Broadcast(nmc.ServerMessage, "a player left the game")
		c.Pause(nil)
	}
}

func (c *competitiveClock) Stop() {
	c.cancelResumeActions(false)
	c.casualClock.Stop()
}

func (c *competitiveClock) ToCasual() *casualClock { return c.casualClock }
