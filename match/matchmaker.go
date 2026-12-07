// Package match ...
package match

import (
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/bot"
	"github.com/goplease-game/game-server/ds"
	"github.com/goplease-game/game-server/party"
)

// matchmakingTimeout is how long a player can wait in the queue before a bot is paired with them.
// TODO config.
const matchmakingTimeout = 15 * time.Second

// FriendRoomTimeout is how long a friend room's join code stays valid after
// the room is created, whether or not its owner is still connected.
const FriendRoomTimeout = 10 * time.Minute

// deadCodeRetention is how long a used-up or expired code is remembered, so
// a late joiner still learns why it failed instead of seeing "not found".
const deadCodeRetention = FriendRoomTimeout

// ErrFriendRoomNotFound is returned when no room matches the given join code.
var ErrFriendRoomNotFound = errors.New("friend room not found")

// ErrFriendRoomExpired is returned when the room's join code has timed out.
var ErrFriendRoomExpired = errors.New("friend room expired")

// Callback is called when a player has been paired and an arena is ready.
type Callback func(arena *game.Arena, playerIndex int)

// friendRoom holds a waiting player in Play With Friend mode.
type friendRoom struct {
	entry queueEntry
	code  string
	// expires is when the join code stops being valid.
	expires time.Time
	// ownerUser is the signed-in user behind the room's creator, captured
	// when the room is made. It stays useful after the owner disconnects and
	// its live profile is no longer available.
	ownerUser ds.ID
}

// deadCode remembers a code that can no longer start a game. It keeps the
// code reserved (so a new room never hands out the same code again) and
// remembers what to tell a late joiner: "expired" for a code whose lifetime
// ended, "not found" for one that was already used up.
type deadCode struct {
	// forgetAt is when the code may be reused and the entry dropped.
	forgetAt time.Time
	expired  bool
}

// codeAlphabet excludes visually ambiguous characters (0, O, 1, I).
const codeAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

// queueEntry holds a waiting player's ID, callback, and the time they joined the queue.
type queueEntry struct {
	playerID ds.ID
	cb       Callback
	at       time.Time
	isBot    bool
}

// Profile is the signed-in user behind a player connection.
type Profile struct {
	UserID   ds.ID
	Username string
	// Party is the party the user plays; nil means the default party.
	Party *party.Party
}

// ProfileFunc returns the signed-in user for a player, or false for guests.
type ProfileFunc func(playerID ds.ID) (Profile, bool)

// ErrSameUser is returned when a user tries to join their own friend room
// from another connection.
var ErrSameUser = errors.New("cannot play against yourself")

// Matchmaker pairs players, manages active arenas, and spawns bots for players who wait too long.
type Matchmaker struct {
	mu          sync.Mutex
	queue       []queueEntry
	arenas      sync.Map // ds.ID → *game.Arena
	playerArena sync.Map // ds.ID → *game.Arena
	notify      Callback
	profile     ProfileFunc
	playerCount atomic.Int64

	// friendMu guards friendRooms and deadCodes. Every friend-room decision
	// (create, claim, cancel, expire) happens under it, so a code can never be
	// handed to two joiners or be both claimed and expired at the same time.
	friendMu    sync.Mutex
	friendRooms map[string]*friendRoom // code → live room
	deadCodes   map[string]deadCode    // code → why it stopped working

	// now reads the clock; tests replace it to exercise expiry without waiting.
	now func() time.Time
}

// New creates a Matchmaker and starts the background queue watcher.
// profile tells signed-in players from guests; it may be nil.
func New(notify Callback, profile ProfileFunc) *Matchmaker {
	return NewWithClock(notify, profile, time.Now)
}

// NewWithClock is like New but reads the current time from now. Tests use it
// to exercise the join code's lifetime without waiting ten minutes.
func NewWithClock(notify Callback, profile ProfileFunc, now func() time.Time) *Matchmaker {
	mm := &Matchmaker{
		notify:      notify,
		profile:     profile,
		friendRooms: make(map[string]*friendRoom),
		deadCodes:   make(map[string]deadCode),
		now:         now,
	}
	go mm.watchQueue()
	return mm
}

// Enqueue adds a player to the queue, or pairs them immediately if someone is already waiting.
func (mm *Matchmaker) Enqueue(playerID ds.ID, isBot bool, cb Callback) {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	// Guard against duplicate queue entries for the same player.
	for _, e := range mm.queue {
		if e.playerID == playerID {
			return
		}
	}

	// Pair with the longest-waiting player that is not the same user
	// signed in from another connection.
	opponentIdx := -1
	for i, e := range mm.queue {
		if !mm.sameUser(e.playerID, playerID) {
			opponentIdx = i
			break
		}
	}

	if opponentIdx >= 0 {
		opponent := mm.queue[opponentIdx]
		mm.queue = append(mm.queue[:opponentIdx], mm.queue[opponentIdx+1:]...)

		p1 := mm.newPlayer(opponent.playerID, mm.nameFor(opponent.isBot), 0, opponent.isBot)
		p2 := mm.newPlayer(playerID, mm.nameFor(isBot), 1, isBot)
		arena := mm.createArena(p1, p2)

		log.Printf("[match] paired %s vs %s in arena %s", opponent.playerID, playerID, arena.ID)

		go opponent.cb(arena, 0)
		go cb(arena, 1)
		return
	}

	mm.queue = append(mm.queue, queueEntry{
		playerID: playerID,
		cb:       cb,
		at:       time.Now(),
		isBot:    isBot,
	})
}

// Cancel removes a player from the queue. No-op if the player is not queued.
func (mm *Matchmaker) Cancel(playerID ds.ID) {
	mm.mu.Lock()
	defer mm.mu.Unlock()
	for i, e := range mm.queue {
		if e.playerID == playerID {
			mm.queue = append(mm.queue[:i], mm.queue[i+1:]...)
			log.Printf("[match] player %s removed from queue", playerID)
			return
		}
	}
}

// Arena returns the active arena with the given ID, or nil if not found.
func (mm *Matchmaker) Arena(arenaID ds.ID) *game.Arena {
	v, ok := mm.arenas.Load(arenaID)
	if !ok {
		return nil
	}

	return v.(*game.Arena)
}

// CloseArena removes an arena from memory once the match is over.
func (mm *Matchmaker) CloseArena(id ds.ID) {
	if ar := mm.Arena(id); ar != nil {
		for _, p := range ar.Players {
			mm.playerArena.Delete(p.ID)
		}
	}

	mm.arenas.Delete(id)
	log.Printf("[match] arena %s closed", id)
}

// ArenaByPlayerID returns the arena the given player is currently in, or nil.
func (mm *Matchmaker) ArenaByPlayerID(playerID ds.ID) *game.Arena {
	v, ok := mm.playerArena.Load(playerID)
	if !ok {
		return nil
	}

	return v.(*game.Arena)
}

// CreateFriendRoom creates a waiting room and returns its join code.
//
// Making a room retires any rooms the same player still had waiting: the
// player asked for a new code, so the old ones must stop working.
func (mm *Matchmaker) CreateFriendRoom(playerID ds.ID, cb Callback) string {
	mm.friendMu.Lock()
	defer mm.friendMu.Unlock()

	now := mm.now()
	mm.retireRoomsOfLocked(playerID, now)
	mm.cleanDeadCodesLocked(now)

	code := mm.reserveCodeLocked(now)
	ownerUser, _ := mm.userOf(playerID)

	mm.friendRooms[code] = &friendRoom{
		entry:     queueEntry{playerID: playerID, cb: cb, at: now},
		code:      code,
		expires:   now.Add(FriendRoomTimeout),
		ownerUser: ownerUser,
	}

	log.Printf("[match] friend room created by %s, code %s", playerID, code)
	return code
}

// JoinFriendRoom finds the room by code and starts the game.
// Returns an error if the code is not found or has expired. A code is
// claimed by at most one joiner: the room is removed while mm.friendMu is
// held, so two joiners racing for the same code cannot both start a game.
func (mm *Matchmaker) JoinFriendRoom(code string, playerID ds.ID, cb Callback) error {
	mm.friendMu.Lock()

	now := mm.now()
	mm.cleanDeadCodesLocked(now)

	room, ok := mm.friendRooms[code]
	if !ok {
		// The code was used up, cancelled or expired earlier; remember which,
		// so the joiner gets the same answer whenever it asks.
		expired := mm.deadCodes[code].expired
		mm.friendMu.Unlock()
		if expired {
			return ErrFriendRoomExpired
		}
		return ErrFriendRoomNotFound
	}

	if !now.Before(room.expires) {
		mm.expireRoomLocked(room, now)
		mm.friendMu.Unlock()
		return ErrFriendRoomExpired
	}

	// Keep the room open: the owner is still waiting for someone else.
	if mm.sameUserAsRoom(room, playerID) {
		mm.friendMu.Unlock()
		return ErrSameUser
	}

	// Claim the room: whoever gets here first removes it, and the losers
	// find it already gone.
	delete(mm.friendRooms, code)
	mm.deadCodes[code] = deadCode{forgetAt: now.Add(deadCodeRetention)}
	mm.friendMu.Unlock()

	p1 := mm.newPlayer(room.entry.playerID, mm.nextPlayerName(), 0, false)
	p2 := mm.newPlayer(playerID, mm.nextPlayerName(), 1, false)
	arena := mm.createArena(p1, p2)
	arena.Friendly = true

	log.Printf("[match] friend game started: %s vs %s in arena %s (code %s)",
		room.entry.playerID, playerID, arena.ID, code)

	go room.entry.cb(arena, 0)
	go cb(arena, 1)
	return nil
}

// CancelFriendRoom removes every friend room created by playerID.
// The codes stop working at once and a joiner is told they expired.
func (mm *Matchmaker) CancelFriendRoom(playerID ds.ID) {
	mm.friendMu.Lock()
	defer mm.friendMu.Unlock()

	now := mm.now()
	mm.retireRoomsOfLocked(playerID, now)
}

// expireRoomLocked turns a live room into an expired code. The caller must
// hold mm.friendMu.
func (mm *Matchmaker) expireRoomLocked(room *friendRoom, now time.Time) {
	delete(mm.friendRooms, room.code)
	mm.deadCodes[room.code] = deadCode{expired: true, forgetAt: now.Add(deadCodeRetention)}
	log.Printf("[match] friend room %s expired", room.code)
}

// retireRoomsOfLocked marks every live room created by this player as
// expired and removes it, releasing the room. Rooms the same signed-in user
// opened from another connection are retired too: one person should not keep
// several rooms waiting at once, and a join from their own other connection
// must never start a game. The caller must hold mm.friendMu.
func (mm *Matchmaker) retireRoomsOfLocked(playerID ds.ID, now time.Time) {
	ownUser, signedIn := mm.userOf(playerID)
	for code, room := range mm.friendRooms {
		ours := room.entry.playerID == playerID
		if !ours && signedIn && !ownUser.IsNil() && room.ownerUser == ownUser {
			ours = true
		}
		if !ours {
			continue
		}
		mm.expireRoomLocked(room, now)
		log.Printf("[match] friend room %s retired by %s", code, playerID)
	}
}

// cleanDeadCodesLocked drops tombstones whose retention has passed, so the
// table does not grow without bound. The caller must hold mm.friendMu.
func (mm *Matchmaker) cleanDeadCodesLocked(now time.Time) {
	for code, dead := range mm.deadCodes {
		if !now.Before(dead.forgetAt) {
			delete(mm.deadCodes, code)
		}
	}
}

// reserveCodeLocked returns a code that no live room or tombstone uses.
// The caller must hold mm.friendMu.
func (mm *Matchmaker) reserveCodeLocked(now time.Time) string {
	for {
		code := mm.generateCode()
		if _, live := mm.friendRooms[code]; live {
			continue
		}
		if dead, used := mm.deadCodes[code]; used && now.Before(dead.forgetAt) {
			continue
		}
		return code
	}
}

// sameUserAsRoom reports whether playerID belongs to the same person that
// created the room, comparing connection IDs and the signed-in user captured
// at creation time (which survives the owner disconnecting).
func (mm *Matchmaker) sameUserAsRoom(room *friendRoom, playerID ds.ID) bool {
	if room.entry.playerID == playerID {
		return true
	}

	if !room.ownerUser.IsNil() {
		if prof, ok := mm.profileOf(playerID); ok && prof.UserID == room.ownerUser {
			return true
		}
	}

	return mm.sameUser(room.entry.playerID, playerID)
}

// userOf returns the signed-in user behind playerID, or the nil ID.
func (mm *Matchmaker) userOf(playerID ds.ID) (ds.ID, bool) {
	prof, ok := mm.profileOf(playerID)
	if !ok {
		return ds.NilID, false
	}

	return prof.UserID, true
}

// watchQueue periodically checks for players who have been waiting too long and pairs them with a bot.
func (mm *Matchmaker) watchQueue() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		mm.promoteStaleEntries()
		mm.cleanStaleFriendRooms()
	}
}

// promoteStaleEntries spawns bots for any players who have been waiting longer than matchmakingTimeout.
func (mm *Matchmaker) promoteStaleEntries() {
	mm.mu.Lock()

	now := time.Now()
	remaining := mm.queue[:0] // Re-use queue memory to perform an in-place filter.
	var toSpawn []queueEntry

	for _, e := range mm.queue {
		if now.Sub(e.at) >= matchmakingTimeout && !e.isBot {
			toSpawn = append(toSpawn, e)
		} else {
			remaining = append(remaining, e)
		}
	}
	mm.queue = remaining
	mm.mu.Unlock()

	for _, e := range toSpawn {
		b := bot.New()
		botID, err := b.Connect()
		if err != nil {
			log.Printf("[match] failed to spawn bot: %v", err)
			mm.mu.Lock()
			mm.queue = append(mm.queue, e)
			mm.mu.Unlock()
			continue
		}
		log.Printf("[match] spawned bot %s for player %s", botID, e.playerID)

		// Place the user back into the system so that the next Enqueue pass links them with the new bot instance.
		mm.mu.Lock()
		mm.queue = append(mm.queue, e)
		mm.mu.Unlock()

		mm.Enqueue(botID, true, mm.notify)
	}
}

// createArena creates a new arena, registering it and both players in the lookup maps.
func (mm *Matchmaker) createArena(p1, p2 *game.Player) *game.Arena {
	arena := game.NewArena(p1, p2)
	mm.arenas.Store(arena.ID, arena)
	mm.playerArena.Store(p1.ID, arena)
	mm.playerArena.Store(p2.ID, arena)

	return arena
}

// newPlayer creates a player with the given ID and name. A signed-in user
// plays their own party; guests and bots play the default one.
func (mm *Matchmaker) newPlayer(playerID ds.ID, name string, index int, isBot bool) *game.Player {
	prof, signedIn := mm.profileOf(playerID)
	signedIn = signedIn && !isBot

	pt := party.Default()
	if signedIn && prof.Party != nil {
		pt = *prof.Party
	}

	p := game.NewPlayer(playerID, name, index, game.StartingUnits(playerID, pt))
	p.IsBot = isBot

	if signedIn {
		p.UserID = prof.UserID
		p.Name = prof.Username
	}

	return p
}

// profileOf returns the signed-in user behind playerID, if any.
func (mm *Matchmaker) profileOf(playerID ds.ID) (Profile, bool) {
	if mm.profile == nil {
		return Profile{}, false
	}

	return mm.profile(playerID)
}

// sameUser reports whether two player connections belong to the same person:
// the same connection, or the same signed-in user on two connections.
func (mm *Matchmaker) sameUser(a, b ds.ID) bool {
	if a == b {
		return true
	}

	pa, okA := mm.profileOf(a)
	pb, okB := mm.profileOf(b)

	return okA && okB && pa.UserID == pb.UserID
}

// nameFor returns a bot name or the next sequential player name.
func (mm *Matchmaker) nameFor(isBot bool) string {
	if isBot {
		return bot.PlayerName()
	}
	return mm.nextPlayerName()
}

// nextPlayerName returns the next sequential guest name, e.g. "Player 1", "Player 2".
func (mm *Matchmaker) nextPlayerName() string {
	return fmt.Sprintf("Player %d", mm.playerCount.Add(1))
}

// generateCode returns a random 6-character uppercase code from codeAlphabet.
func (mm *Matchmaker) generateCode() string {
	b := make([]byte, 6) //nolint:mnd
	for i := range b {
		b[i] = codeAlphabet[rand.IntN(len(codeAlphabet))] //nolint:gosec
	}
	return string(b)
}

// cleanStaleFriendRooms removes friend rooms whose join code has expired.
func (mm *Matchmaker) cleanStaleFriendRooms() {
	mm.friendMu.Lock()
	defer mm.friendMu.Unlock()

	now := mm.now()
	for _, room := range mm.friendRooms {
		if !now.Before(room.expires) {
			mm.expireRoomLocked(room, now)
		}
	}
	mm.cleanDeadCodesLocked(now)
}
