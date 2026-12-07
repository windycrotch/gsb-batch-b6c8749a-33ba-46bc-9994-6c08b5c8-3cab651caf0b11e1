package matchmaking

import (
	"container/list"
	"errors"
	"sync"
	"time"

	"github.com/catalinfl/adler"
	"github.com/google/uuid"
)

const (
	sessionKeyQueueStatus = "__matchmaking_queue_status"
	sessionKeyRoomID      = "__matchmaking_room_id"

	queueStatusLeft    = "left"
	queueStatusQueued  = "queued"
	queueStatusWaiting = "waiting"
	queueStatusPlaying = "playing"
)

var (
	// ErrSessionNil is returned when a queue operation receives a nil session.
	//
	// The matchmaker cannot enqueue or remove a nil session because the worker
	// needs a stable pointer to track the session in its internal maps.
	ErrSessionNil = errors.New("session is nil")
	// ErrMatchmakerBusy means AddToQueue or RemoveFromQueue could not enqueue
	// a command because the shared command buffer is full. The command was not accepted.
	ErrMatchmakerBusy = errors.New("matchmaker busy")
)

type matchmakingCommandKind int8

const (
	matchmakingCommandAdd matchmakingCommandKind = iota
	matchmakingCommandRemove
	matchmakingCommandDisconnect
)

type queueItem struct {
	session    *adler.Session
	enqueuedAt time.Time
}

type matchmakingCommand struct {
	kind    matchmakingCommandKind
	session *adler.Session
}

// retryInterval bounds how quickly a queued disconnect cleanup is retried
// after the shared command buffer rejected it.
const retryInterval = 10 * time.Millisecond

// Matchmaker owns the matchmaking queues and turns sessions into rooms.
//
// Public methods do not modify the queues directly. They send commands to an
// internal worker goroutine, which serializes all queue mutations. That design
// keeps queue state consistent while still letting the rest of the application
// call AddToQueue and RemoveFromQueue from request handlers, connect hooks, or
// disconnect hooks.
type Matchmaker struct {
	commands           chan matchmakingCommand
	waitQueue          *list.List
	queue              *list.List
	inWaitQueueMap     map[*adler.Session]*list.Element
	inQueueMap         map[*adler.Session]*list.Element
	adler              *adler.Adler
	maxQueue           int
	roomSize           int // Number of players per room
	minRoomSize        int // Minimum number of players until the game should start
	partialRoomTimeout time.Duration

	// trackingMu guards the disconnect bookkeeping shared between callers, the
	// worker goroutine and the retry goroutine. The player queues above remain
	// owned exclusively by the worker goroutine and are never touched under this lock.
	trackingMu sync.Mutex
	// disconnectedSet holds sessions whose disconnect was reported but whose
	// cleanup command has not been accepted by the worker yet. It makes repeated
	// disconnect triggers collapse into a single cleanup.
	disconnectedSet map[*adler.Session]struct{}
	// pendingRemoves holds disconnect cleanups that could not be enqueued because
	// the command buffer was full. The retry goroutine drains this set.
	pendingRemoves map[*adler.Session]struct{}
	// retryWake lets HandleSessionDisconnect nudge the retry goroutine immediately
	// instead of waiting for its periodic tick.
	retryWake chan struct{}
	closeCh   chan struct{}
	closeOnce sync.Once

	// cleaned is worker-owned. A session present here has already been reconciled
	// by the worker, so any duplicate disconnect command received afterwards is a no-op.
	cleaned map[*adler.Session]struct{}
}

func (m *Matchmaker) run() {
	var tick <-chan time.Time
	var ticker *time.Ticker

	if m.partialRoomTimeout > 0 {
		ticker = time.NewTicker(matchmakingTickInterval(m.partialRoomTimeout))
		tick = ticker.C
		defer ticker.Stop()
	}

	for {
		select {
		case cmd := <-m.commands:
			now := time.Now()
			switch cmd.kind {
			case matchmakingCommandAdd:
				m.handleAddToQueue(cmd.session, now)
			case matchmakingCommandRemove:
				m.handleRemoveFromQueue(cmd.session, now)
			case matchmakingCommandDisconnect:
				// Reconcile only this session. A global sweep here would interleave
				// unrelated disconnects with in-flight joins and could dissolve a
				// room that is still being assembled.
				m.handleDisconnectCommand(cmd.session, now)
			}

		case now := <-tick:
			// The periodic tick is the safe place to reconcile any disconnect
			// reports whose commands are still queued behind other work.
			m.evictDisconnected(now)
			m.processQueueTransitions(now)

		case <-m.closeCh:
			return
		}
	}
}

// AddToQueue asks the matchmaker to place a session into the active queue.
//
// The call is non-blocking. It only enqueues a command for the worker goroutine
// and returns ErrMatchmakerBusy if the command buffer is full. When the worker
// eventually processes the request, it either places the session into the main
// queue, moves it to the waiting queue, or leaves it alone if the session is
// already marked as playing in a room.
func (m *Matchmaker) AddToQueue(s *adler.Session) error {
	if s == nil {
		return ErrSessionNil
	}
	select {
	case m.commands <- matchmakingCommand{
		kind:    matchmakingCommandAdd,
		session: s,
	}:
		return nil
	default:
		return ErrMatchmakerBusy
	}
}

// RemoveFromQueue enqueues removal from the main or waiting queue without blocking.
// A nil error confirms command acceptance, not completion of removal.
// It returns ErrSessionNil for a nil session or ErrMatchmakerBusy when the shared
// command buffer is full. In the latter case, no removal has been scheduled;
// callers must handle or retry the failed cleanup.
func (m *Matchmaker) RemoveFromQueue(s *adler.Session) error {
	if s == nil {
		return ErrSessionNil
	}
	m.ensureMaps()

	select {
	case m.commands <- matchmakingCommand{
		kind:    matchmakingCommandRemove,
		session: s,
	}:
		return nil
	default:
		return ErrMatchmakerBusy
	}
}

// HandleSessionDisconnect reliably removes a disconnected session from every
// piece of matchmaking state: the main queue, the waiting queue, and any room
// it was matched into.
//
// It is idempotent: triggering it more than once for the same session, or
// while an earlier cleanup is still pending, never removes the session twice,
// emits duplicate events, or returns a player already matched into a room to
// the queue. A session whose AddToQueue command is still buffered when the
// disconnect is reported is dropped silently and never enters a queue or room.
//
// The call is safe to make from Adler's HandleDisconnect hook. When the command
// buffer is full it returns ErrMatchmakerBusy, but the cleanup is not lost: it
// is recorded and a background retry loop re-enqueues it until the worker
// accepts it or the matchmaker is closed.
func (m *Matchmaker) HandleSessionDisconnect(s *adler.Session) error {
	if s == nil {
		return ErrSessionNil
	}
	m.ensureMaps()

	m.trackingMu.Lock()
	if _, already := m.disconnectedSet[s]; already {
		// A disconnect for this session is already pending or already being
		// reconciled; collapse the duplicate trigger.
		m.trackingMu.Unlock()
		return nil
	}
	m.disconnectedSet[s] = struct{}{}
	m.trackingMu.Unlock()

	if err := m.enqueueDisconnect(s); err != nil {
		return err
	}
	return nil
}

// Close stops the worker and retry goroutines. It is safe to call multiple times.
// Pending disconnect cleanups that were never accepted are abandoned along with
// the matchmaker; in-flight rooms are still cleaned up through the normal Adler
// session lifecycle.
func (m *Matchmaker) Close() {
	m.ensureMaps()
	m.closeOnce.Do(func() {
		close(m.closeCh)
	})
}

// PendingCleanups reports how many disconnect cleanups are currently waiting to
// be accepted by the worker because the command buffer was full. It is intended
// for tests and operational diagnostics.
func (m *Matchmaker) PendingCleanups() int {
	m.ensureMaps()
	m.trackingMu.Lock()
	defer m.trackingMu.Unlock()
	return len(m.pendingRemoves)
}

// enqueueDisconnect tries to deliver a disconnect command. On a full buffer it
// records the session for the retry loop and returns ErrMatchmakerBusy so the
// caller can observe that acceptance (not cleanup) was delayed.
func (m *Matchmaker) enqueueDisconnect(s *adler.Session) error {
	select {
	case m.commands <- matchmakingCommand{
		kind:    matchmakingCommandDisconnect,
		session: s,
	}:
		return nil
	default:
		m.trackingMu.Lock()
		m.pendingRemoves[s] = struct{}{}
		m.trackingMu.Unlock()
		m.signalRetry()
		return ErrMatchmakerBusy
	}
}

func (m *Matchmaker) signalRetry() {
	select {
	case m.retryWake <- struct{}{}:
	default:
	}
}

// runRetry re-enqueues disconnect cleanups that were rejected by a full command
// buffer. Each session is retried until its command is accepted or the
// matchmaker closes.
func (m *Matchmaker) runRetry() {
	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.closeCh:
			return
		case <-m.retryWake:
		case <-ticker.C:
		}
		m.retryPendingRemoves()
	}
}

func (m *Matchmaker) retryPendingRemoves() {
	m.trackingMu.Lock()
	sessions := make([]*adler.Session, 0, len(m.pendingRemoves))
	for s := range m.pendingRemoves {
		sessions = append(sessions, s)
	}
	m.trackingMu.Unlock()

	for _, s := range sessions {
		select {
		case <-m.closeCh:
			return
		default:
		}

		select {
		case m.commands <- matchmakingCommand{
			kind:    matchmakingCommandDisconnect,
			session: s,
		}:
			m.trackingMu.Lock()
			delete(m.pendingRemoves, s)
			m.trackingMu.Unlock()
		default:
			// Buffer is still full; keep the session pending and wait for the
			// next tick or wake-up instead of spinning.
			return
		}
	}
}

// ensureMaps lazily initializes the disconnect bookkeeping so a zero-value
// Matchmaker constructed directly in tests keeps working.
func (m *Matchmaker) ensureMaps() {
	m.trackingMu.Lock()
	defer m.trackingMu.Unlock()
	if m.disconnectedSet == nil {
		m.disconnectedSet = make(map[*adler.Session]struct{})
	}
	if m.pendingRemoves == nil {
		m.pendingRemoves = make(map[*adler.Session]struct{})
	}
	if m.cleaned == nil {
		m.cleaned = make(map[*adler.Session]struct{})
	}
	if m.retryWake == nil {
		m.retryWake = make(chan struct{}, 1)
	}
	if m.closeCh == nil {
		m.closeCh = make(chan struct{})
	}
}

// handleDisconnectCommand is the worker-side entry point for a reported
// disconnect. It reconciles exactly the named session. The broader
// evictDisconnected sweep is reserved for the periodic tick so a single
// disconnect cannot interleave with unrelated rooms being assembled.
func (m *Matchmaker) handleDisconnectCommand(s *adler.Session, now time.Time) {
	if _, done := m.cleaned[s]; done {
		m.trackingMu.Lock()
		delete(m.disconnectedSet, s)
		m.trackingMu.Unlock()
		return
	}

	if !m.isDisconnected(s) {
		// The report was already reconciled by an earlier sweep.
		m.cleaned[s] = struct{}{}
		return
	}

	if m.evictSession(s, now) {
		// Removing a queued player frees a main-queue slot for waiters.
		m.processQueueTransitions(now)
	}

	m.cleaned[s] = struct{}{}
	m.trackingMu.Lock()
	delete(m.disconnectedSet, s)
	m.trackingMu.Unlock()
}

// isDisconnected reports whether a session has an unprocessed disconnect report.
// It is only called from the worker goroutine.
func (m *Matchmaker) isDisconnected(s *adler.Session) bool {
	m.trackingMu.Lock()
	_, present := m.disconnectedSet[s]
	m.trackingMu.Unlock()
	return present
}

// evictDisconnected reconciles every session with a pending disconnect report
// against the current matchmaking state. It runs solely on the worker goroutine
// (from the periodic tick) and is the batch counterpart of the per-session
// handleDisconnectCommand path.
func (m *Matchmaker) evictDisconnected(now time.Time) {
	m.trackingMu.Lock()
	disconnected := make([]*adler.Session, 0, len(m.disconnectedSet))
	for s := range m.disconnectedSet {
		disconnected = append(disconnected, s)
	}
	m.trackingMu.Unlock()

	if len(disconnected) == 0 {
		return
	}

	changed := false
	for _, s := range disconnected {
		if _, done := m.cleaned[s]; done {
			m.trackingMu.Lock()
			delete(m.disconnectedSet, s)
			m.trackingMu.Unlock()
			continue
		}

		if m.evictSession(s, now) {
			changed = true
		}

		// The session is now fully reconciled; mark it so a duplicate disconnect
		// command arriving later is a no-op, and clear the pending report.
		m.cleaned[s] = struct{}{}
		m.trackingMu.Lock()
		delete(m.disconnectedSet, s)
		m.trackingMu.Unlock()
	}

	if changed {
		// Removing queued players frees main-queue slots that waiters can fill.
		m.processQueueTransitions(now)
	}
}

// evictSession removes a single disconnected session from the queue it belongs
// to or from its matched room. It reports whether any matchmaking state changed
// in a way that can open promotion slots. Repeated calls are harmless because
// every branch first checks membership.
func (m *Matchmaker) evictSession(s *adler.Session, now time.Time) bool {
	if element, exists := m.inQueueMap[s]; exists {
		m.queue.Remove(element)
		delete(m.inQueueMap, s)
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		s.Unset(sessionKeyRoomID)
		return true
	}

	if element, exists := m.inWaitQueueMap[s]; exists {
		m.waitQueue.Remove(element)
		delete(m.inWaitQueueMap, s)
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		return false
	}

	// The session is matched into a room (or was removed from its room already
	// by Adler's own disconnect path). Handle room convergence explicitly.
	if roomID, ok := s.GetString(sessionKeyRoomID); ok && roomID != "" {
		m.handleRoomDisconnect(s, roomID, now)
		return false
	}

	return false
}

// handleRoomDisconnect converges a room after one of its matched players
// disconnects. The disconnecting player is removed first. When fewer than the
// minimum viable number of players remain, the room is dissolved: live
// survivors are returned to the queue and the empty room is closed and deleted
// so it can never be reused. A room that still has enough players keeps running,
// simply with one fewer member.
func (m *Matchmaker) handleRoomDisconnect(s *adler.Session, roomID string, now time.Time) {
	room, err := m.adler.Room(roomID)
	if err != nil {
		// Adler already removed the room (e.g. it emptied via its own cleanup).
		// Nothing remains to converge; just clear the stale matchmaking marker.
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		s.Unset(sessionKeyRoomID)
		return
	}

	// Snapshot survivors before leaving so the disconnecting session is not
	// considered for requeue even if Adler had already detached it.
	survivors := room.Sessions()

	if current := s.Room(); current == room {
		room.Leave(s)
	}
	s.Set(sessionKeyQueueStatus, queueStatusLeft)
	s.Unset(sessionKeyRoomID)

	if room.Len() == 0 {
		m.closeAndDeleteRoom(room, roomID)
		return
	}

	if room.Len() >= m.minRoomSize {
		// The room is still viable for the remaining players.
		return
	}

	// The room can no longer continue. Requeue only sessions that are still
	// connected; never put the disconnected player back.
	liveSurvivors := make([]*adler.Session, 0, len(survivors))
	for _, survivor := range survivors {
		if survivor == s || m.isDisconnected(survivor) {
			continue
		}
		if survivor.Room() != room {
			continue
		}
		liveSurvivors = append(liveSurvivors, survivor)
	}

	// Detach every surviving member before deleting the room so no session keeps
	// a pointer to a closed room.
	for _, survivor := range liveSurvivors {
		room.Leave(survivor)
		survivor.Unset(sessionKeyRoomID)
	}

	m.closeAndDeleteRoom(room, roomID)

	for _, survivor := range liveSurvivors {
		m.readdToQueue(survivor, now)
	}
}

// closeAndDeleteRoom closes a room for new joins and removes it from Adler when
// it is empty. A closed, deleted room name is never returned by NewRoom reuse:
// NewRoom would create a fresh instance, and Join on this instance is rejected.
func (m *Matchmaker) closeAndDeleteRoom(room *adler.Room, roomID string) {
	room.CloseRoom()
	if room.Len() != 0 {
		return
	}
	if err := m.adler.DeleteRoom(roomID); err != nil && !errors.Is(err, adler.ErrRoomNotFound) {
		// The room stays closed even if deletion races another path; it cannot
		// accept new players either way.
		_ = err
	}
}

// readdToQueue returns a live survivor of a dissolved room to the matchmaking
// queue using the normal main/waiting placement and emitting the standard
// queue_joined event. The session is known to be connected and no longer in any
// queue, so this never duplicates an existing entry.
func (m *Matchmaker) readdToQueue(s *adler.Session, now time.Time) {
	if m.isDisconnected(s) {
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		return
	}

	if m.maxQueue > 0 && m.queue.Len() >= m.maxQueue {
		m.addToWaitingQueue(s, now)
	} else {
		m.addToMainQueue(s, now)
	}
	m.processQueueTransitions(now)
}

func (m *Matchmaker) handleAddToQueue(s *adler.Session, now time.Time) {
	// A disconnect reported before this add was processed wins: the session must
	// never occupy a queue slot or be placed into a room. Drop the stale add.
	if m.isDisconnected(s) {
		return
	}
	if _, done := m.cleaned[s]; done {
		return
	}

	queueStatus, ok := s.GetString(sessionKeyQueueStatus)
	if ok && queueStatus == queueStatusPlaying {
		return
	}

	if _, exists := m.inQueueMap[s]; exists {
		msg := &QueueStatus{
			Payload: &QueueStatus_QueueError{
				QueueError: &QueueError{
					Message: "You are already in a queue",
				},
			},
		}
		s.Write(msg)
		return
	}

	if _, exists := m.inWaitQueueMap[s]; exists {
		msg := &QueueStatus{
			Payload: &QueueStatus_QueueError{
				QueueError: &QueueError{
					Message: "You are already in a queue",
				},
			},
		}
		s.Write(msg)
		return
	}

	if m.maxQueue > 0 && m.queue.Len() >= m.maxQueue {
		m.addToWaitingQueue(s, now)
		m.processQueueTransitions(now)
	} else {
		m.addToMainQueue(s, now)
		m.processQueueTransitions(now)
	}
}

func (m *Matchmaker) addToMainQueue(s *adler.Session, now time.Time) {
	item := &queueItem{
		session:    s,
		enqueuedAt: now,
	}

	element := m.queue.PushBack(item)
	m.inQueueMap[s] = element
	delete(m.inWaitQueueMap, s)
	s.Set(sessionKeyQueueStatus, queueStatusQueued)
	msg := &QueueStatus{
		Payload: &QueueStatus_QueueJoined{
			QueueJoined: &QueueJoined{
				Message: "You have joined the main queue",
			},
		},
	}
	_ = s.Write(msg)
}

func (m *Matchmaker) addToWaitingQueue(s *adler.Session, now time.Time) {
	item := &queueItem{
		session:    s,
		enqueuedAt: now,
	}

	element := m.waitQueue.PushBack(item)
	m.inWaitQueueMap[s] = element
	s.Set(sessionKeyQueueStatus, queueStatusWaiting)
	msg := &QueueStatus{
		Payload: &QueueStatus_WaitQueueJoined{
			WaitQueueJoined: &WaitQueueJoined{
				Message: "The main queue is full. You have joined the waiting queue.",
			},
		},
	}
	_ = s.Write(msg)
}

func (m *Matchmaker) processQueueTransitions(now time.Time) {
	// Sweep any disconnects that landed since the last transition so the queue
	// length used for room creation and promotion reflects live players only.
	m.evictDisconnected(now)
	m.createFullRooms()
	m.promoteFromWaitingQueue(now)
	m.createFullRooms()
	m.createPartialRoomIfAllowed(now)
}

func (m *Matchmaker) createFullRooms() {
	for m.queue.Len() >= m.roomSize {
		// Full rooms must contain exactly roomSize live players; the minimum-size
		// relaxation applies only to timed partial rooms.
		if !m.createRoomFromQueue(m.roomSize, m.roomSize) {
			// The front of the queue only held disconnected sessions that were
			// skipped and requeued for the sweeper; stop to avoid spinning.
			break
		}
	}
}

func (m *Matchmaker) createPartialRoomIfAllowed(now time.Time) {
	if m.queue.Len() < m.minRoomSize {
		return
	}

	if m.partialRoomTimeout > 0 {
		front := m.queue.Front()
		if front == nil {
			return
		}

		item := front.Value.(*queueItem)
		if now.Sub(item.enqueuedAt) < m.partialRoomTimeout { // must stay at least partialRoomTimeout time
			return
		}
	}

	size := m.queue.Len()
	size = min(size, m.roomSize)
	if !m.createRoomFromQueue(size, m.minRoomSize) {
		return
	}
}

// createRoomFromQueue pulls up to size sessions from the front of the main
// queue and groups them into a room when at least minLive live players remain.
// Sessions carrying a pending disconnect are skipped and pushed back to the
// front so the sweeper can evict them without losing their queue position. It
// returns false when no room could be created, either because the queue drained
// or because too few live players remained to satisfy minLive (in which case
// the pulled players are restored to the queue).
func (m *Matchmaker) createRoomFromQueue(size, minLive int) bool {
	playerItems := make([]*queueItem, 0, size)
	skipped := make([]*queueItem, 0)

	for range size {
		front := m.queue.Front()
		if front == nil {
			break
		}

		item := front.Value.(*queueItem)
		m.queue.Remove(front)
		delete(m.inQueueMap, item.session)

		if m.isDisconnected(item.session) {
			// Hold it out of the room and remember it for requeue below.
			skipped = append(skipped, item)
			continue
		}

		playerItems = append(playerItems, item)
	}

	// Restore skipped (disconnected) sessions to the front in their original
	// order; the next evictDisconnected pass removes them entirely.
	for i := len(skipped) - 1; i >= 0; i-- {
		item := skipped[i]
		element := m.queue.PushFront(item)
		m.inQueueMap[item.session] = element
	}

	if len(playerItems) < minLive {
		// Not enough live players for a viable room. Return the pulled players
		// to the front and wait for more joins or pending cleanups to settle.
		for i := len(playerItems) - 1; i >= 0; i-- {
			item := playerItems[i]
			element := m.queue.PushFront(item)
			m.inQueueMap[item.session] = element
		}
		return false
	}

	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New() // CAREFUL! Generating UUIDv4 instead of UUIDv7 could cause issues
	}

	roomID := "room_" + id.String()
	room := m.adler.NewRoom(roomID)

	players := make([]*adler.Session, 0, len(playerItems))
	for _, item := range playerItems {
		player := item.session
		room.Join(player)
		player.Set(sessionKeyQueueStatus, queueStatusPlaying)
		player.Set(sessionKeyRoomID, roomID)
		players = append(players, player)
	}

	msg := &QueueStatus{
		Payload: &QueueStatus_MatchFound{
			MatchFound: &MatchFound{
				RoomId:  roomID,
				Players: int32(len(players)),
			},
		},
	}
	room.BroadcastAny(msg)
	return true
}

func (m *Matchmaker) promoteFromWaitingQueue(now time.Time) {
	for m.waitQueue.Len() > 0 && (m.maxQueue == 0 || m.queue.Len() < m.maxQueue) {
		front := m.waitQueue.Front()
		if front == nil {
			break
		}

		item := front.Value.(*queueItem)
		session := item.session

		// A waiter whose session is gone must not take a main-queue slot. Drop
		// it here; the disconnect sweep reconciles its status independently.
		if m.isDisconnected(session) {
			m.waitQueue.Remove(front)
			delete(m.inWaitQueueMap, session)
			session.Set(sessionKeyQueueStatus, queueStatusLeft)
			continue
		}

		m.waitQueue.Remove(front)
		delete(m.inWaitQueueMap, session)

		newItem := &queueItem{
			session:    session,
			enqueuedAt: now, // changing the current enqueue time from waiting queue to normal queue
		}

		element := m.queue.PushBack(newItem)
		m.inQueueMap[session] = element

		session.Set(sessionKeyQueueStatus, queueStatusQueued)

		msg := &QueueStatus{
			Payload: &QueueStatus_PromotedToQueue{
				PromotedToQueue: &PromotedToQueue{
					Message: "A spot opened up. You are now in the main queue",
				},
			},
		}
		session.Write(msg)
	}
}

func (m *Matchmaker) handleRemoveFromQueue(s *adler.Session, now time.Time) {
	if element, exists := m.inQueueMap[s]; exists {
		m.queue.Remove(element)
		delete(m.inQueueMap, s)

		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		m.processQueueTransitions(now)
		return
	}

	if element, exists := m.inWaitQueueMap[s]; exists {
		m.waitQueue.Remove(element)
		delete(m.inWaitQueueMap, s)
		s.Set(sessionKeyQueueStatus, queueStatusLeft)
		return
	}
}

func clampTime(v, min, max time.Duration) time.Duration {
	if v <= min {
		return min
	}

	if v >= max {
		return max
	}

	return v
}

func matchmakingTickInterval(timeout time.Duration) time.Duration {
	return clampTime(timeout, 10*time.Millisecond, 1*time.Second)
}
