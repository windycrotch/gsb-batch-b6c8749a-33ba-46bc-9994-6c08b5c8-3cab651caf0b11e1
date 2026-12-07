package usecase

import "sync"

// boardPonKey identifies one (board, pon) scope inside a single OLT usecase.
// Each usecase instance is already bound to exactly one OLT, so the scope does
// not need an OLT component — cache-key namespacing (cacheKey) keeps OLTs apart
// in Redis, and this coordinator keeps the read/purge ordering within an OLT.
type boardPonKey struct {
	board int
	pon   int
}

// boardPonCoordinator serializes cache-affecting operations per board/pon.
//
// singleflight alone only coalesces *identical concurrent* calls; it does not
// order a cache purge against a read that is mid-flight (the read can walk
// SNMP, get purged, and then write its pre-purge snapshot back over the purge).
// Here every cache-backed read holds a read lock for its whole duration —
// including the post-SNMP cache backfill — while DeleteCache /
// InvalidateONUCache / UpdateEmptyOnuID hold the write lock. Therefore:
//
//   - a purge waits for all in-flight reads (and their backfills) to finish,
//     then deletes the keys; a read arriving after that takes out a fresh read
//     lock and observes the purged state (cache miss -> live SNMP), never a
//     snapshot written before the purge;
//   - concurrent reads of the same board/pon still run in parallel (RLock is
//     shared), and singleflight on top keeps them from fanning out into
//     duplicate SNMP walks;
//   - different board/pon scopes (and, via separate usecase instances,
//     different OLTs) never block one another.
type boardPonCoordinator struct {
	mu     sync.Mutex
	scopes map[boardPonKey]*sync.RWMutex
}

func newBoardPonCoordinator() *boardPonCoordinator {
	return &boardPonCoordinator{scopes: make(map[boardPonKey]*sync.RWMutex)}
}

// lock returns the RWMutex for one board/pon, creating it on first use. The
// set of board/pon combinations is small and static (derived from config), so
// the map is allowed to grow to that fixed size without eviction.
func (c *boardPonCoordinator) lock(boardID, ponID int) *sync.RWMutex {
	k := boardPonKey{board: boardID, pon: ponID}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, ok := c.scopes[k]
	if !ok {
		l = &sync.RWMutex{}
		c.scopes[k] = l
	}
	return l
}

// read acquires the shared lock for the board/pon and returns its release func.
func (c *boardPonCoordinator) read(boardID, ponID int) func() {
	l := c.lock(boardID, ponID)
	l.RLock()
	return l.RUnlock
}

// write acquires the exclusive lock for the board/pon and returns its release
// func. No read (and thus no cache backfill) can interleave with a write
// section.
func (c *boardPonCoordinator) write(boardID, ponID int) func() {
	l := c.lock(boardID, ponID)
	l.Lock()
	return l.Unlock
}
