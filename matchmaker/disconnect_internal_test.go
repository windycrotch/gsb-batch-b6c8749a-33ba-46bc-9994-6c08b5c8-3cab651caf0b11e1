package matchmaking

import (
	"container/list"
	"errors"
	"testing"
	"time"

	"github.com/catalinfl/adler"
)

// newIdleMatchmaker builds a Matchmaker with all state initialized but without
// starting its worker or retry goroutines, so tests can drive the bookkeeping
// and eviction methods deterministically on a single goroutine.
func newIdleMatchmaker(opts ...MatchmakingOption) *Matchmaker {
	cfg := newMatchmakingConfig(opts...)
	return &Matchmaker{
		commands:           make(chan matchmakingCommand, cfg.CommandBuffer),
		waitQueue:          list.New(),
		queue:              list.New(),
		inWaitQueueMap:     map[*adler.Session]*list.Element{},
		inQueueMap:         map[*adler.Session]*list.Element{},
		adler:              adler.New(),
		maxQueue:           cfg.MaxQueue,
		roomSize:           cfg.RoomSize,
		minRoomSize:        cfg.MinRoomSize,
		partialRoomTimeout: cfg.PartialRoomTimeout,
		disconnectedSet:    map[*adler.Session]struct{}{},
		pendingRemoves:     map[*adler.Session]struct{}{},
		cleaned:            map[*adler.Session]struct{}{},
		retryWake:          make(chan struct{}, 1),
		closeCh:            make(chan struct{}),
	}
}

func TestHandleSessionDisconnectRejectsNil(t *testing.T) {
	m := newIdleMatchmaker()
	if err := m.HandleSessionDisconnect(nil); !errors.Is(err, ErrSessionNil) {
		t.Fatalf("nil session: got=%v want=%v", err, ErrSessionNil)
	}
}

// TestDisconnectRetriedAfterBufferFull verifies the core reliability contract:
// a disconnect cleanup rejected because the command buffer is full must be
// retained and later retried until accepted.
func TestDisconnectRetriedAfterBufferFull(t *testing.T) {
	m := &Matchmaker{commands: make(chan matchmakingCommand, 1)}
	// Initialize disconnect bookkeeping maps and channels without starting
	// any background goroutine.
	m.ensureMaps()
	s := &adler.Session{}

	// Occupy the single command slot so the disconnect cannot be accepted.
	m.commands <- matchmakingCommand{kind: matchmakingCommandAdd, session: s}

	if err := m.HandleSessionDisconnect(s); !errors.Is(err, ErrMatchmakerBusy) {
		t.Fatalf("full buffer: got=%v want=%v", err, ErrMatchmakerBusy)
	}

	m.trackingMu.Lock()
	_, pending := m.pendingRemoves[s]
	_, marked := m.disconnectedSet[s]
	m.trackingMu.Unlock()
	if !pending || !marked {
		t.Fatalf("rejected disconnect was not retained: pending=%v marked=%v", pending, marked)
	}

	// Free a slot and run one retry pass; the cleanup must now be accepted.
	<-m.commands
	m.retryPendingRemoves()

	m.trackingMu.Lock()
	_, stillPending := m.pendingRemoves[s]
	m.trackingMu.Unlock()
	if stillPending {
		t.Fatal("retry did not drain the pending disconnect")
	}

	cmd := <-m.commands
	if cmd.kind != matchmakingCommandDisconnect || cmd.session != s {
		t.Fatalf("retried command mismatch: %#v", cmd)
	}
}

// TestRetryKeepsPendingWhenBufferStillFull verifies that when the buffer remains
// saturated, the session stays pending instead of being silently dropped.
func TestRetryKeepsPendingWhenBufferStillFull(t *testing.T) {
	m := &Matchmaker{commands: make(chan matchmakingCommand, 1)}
	m.ensureMaps()
	s := &adler.Session{}
	m.commands <- matchmakingCommand{kind: matchmakingCommandAdd, session: s}

	if err := m.HandleSessionDisconnect(s); !errors.Is(err, ErrMatchmakerBusy) {
		t.Fatalf("full buffer: got=%v want=%v", err, ErrMatchmakerBusy)
	}

	// Buffer is still full; the retry must leave the session pending.
	m.retryPendingRemoves()
	m.trackingMu.Lock()
	_, stillPending := m.pendingRemoves[s]
	m.trackingMu.Unlock()
	if !stillPending {
		t.Fatal("pending disconnect was lost while the buffer stayed full")
	}
}

// TestDisconnectRetryStopsOnClose ensures the retry loop exits cleanly when the
// matchmaker is closed instead of retrying forever.
func TestDisconnectRetryStopsOnClose(t *testing.T) {
	m := newIdleMatchmaker(WithCommandBuffer(1))
	s := &adler.Session{}
	m.commands <- matchmakingCommand{kind: matchmakingCommandAdd, session: s}
	if err := m.HandleSessionDisconnect(s); !errors.Is(err, ErrMatchmakerBusy) {
		t.Fatalf("full buffer: got=%v want=%v", err, ErrMatchmakerBusy)
	}

	m.Close()
	done := make(chan struct{})
	go func() {
		m.runRetry()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retry goroutine did not stop after Close")
	}
}

// TestRepeatedDisconnectCollapsesToSingleCleanup verifies idempotent triggers.
func TestRepeatedDisconnectCollapsesToSingleCleanup(t *testing.T) {
	m := newIdleMatchmaker()
	s := &adler.Session{}

	for range 5 {
		if err := m.HandleSessionDisconnect(s); err != nil {
			t.Fatalf("disconnect trigger: %v", err)
		}
	}

	m.trackingMu.Lock()
	marked := len(m.disconnectedSet)
	m.trackingMu.Unlock()
	if marked != 1 {
		t.Fatalf("expected one pending disconnect, got=%d", marked)
	}
	if queued := len(m.commands); queued != 1 {
		t.Fatalf("expected one enqueued command, got=%d", queued)
	}
}

func TestEvictFromMainQueue(t *testing.T) {
	m := newIdleMatchmaker(WithRoomSize(4))
	s := &adler.Session{}

	item := &queueItem{session: s, enqueuedAt: time.Now()}
	element := m.queue.PushBack(item)
	m.inQueueMap[s] = element
	s.Set(sessionKeyQueueStatus, queueStatusQueued)

	m.HandleSessionDisconnect(s)
	if !m.evictSession(s, time.Now()) {
		t.Fatal("evicting a main-queue player should report a state change")
	}

	if _, present := m.inQueueMap[s]; present {
		t.Fatal("session still present in main queue map")
	}
	if m.queue.Len() != 0 {
		t.Fatalf("main queue not emptied: len=%d", m.queue.Len())
	}
	if status, _ := s.GetString(sessionKeyQueueStatus); status != queueStatusLeft {
		t.Fatalf("status: got=%q want=%q", status, queueStatusLeft)
	}
}

func TestEvictFromWaitingQueue(t *testing.T) {
	m := newIdleMatchmaker(WithRoomSize(4), WithQueueLength(1))
	s := &adler.Session{}

	item := &queueItem{session: s, enqueuedAt: time.Now()}
	element := m.waitQueue.PushBack(item)
	m.inWaitQueueMap[s] = element
	s.Set(sessionKeyQueueStatus, queueStatusWaiting)

	m.HandleSessionDisconnect(s)
	if m.evictSession(s, time.Now()) {
		t.Fatal("evicting a waiting player must not claim a main-queue slot opened")
	}

	if _, present := m.inWaitQueueMap[s]; present {
		t.Fatal("session still present in waiting queue map")
	}
	if m.waitQueue.Len() != 0 {
		t.Fatalf("waiting queue not emptied: len=%d", m.waitQueue.Len())
	}
}

// TestStaleAddDroppedAfterDisconnect verifies an AddToQueue command that was
// buffered before the disconnect is silently dropped when processed.
func TestStaleAddDroppedAfterDisconnect(t *testing.T) {
	m := newIdleMatchmaker(WithRoomSize(4))
	s := &adler.Session{}

	m.HandleSessionDisconnect(s)
	m.handleAddToQueue(s, time.Now())

	if m.queue.Len() != 0 || len(m.inQueueMap) != 0 {
		t.Fatal("a disconnected session was admitted into the queue")
	}
}

// TestDuplicateDisconnectCommandIsNoOp verifies that processing a second
// disconnect command for an already-cleaned session changes nothing.
func TestDuplicateDisconnectCommandIsNoOp(t *testing.T) {
	m := newIdleMatchmaker(WithRoomSize(4))
	s := &adler.Session{}

	item := &queueItem{session: s, enqueuedAt: time.Now()}
	el := m.queue.PushBack(item)
	m.inQueueMap[s] = el

	m.HandleSessionDisconnect(s)
	m.handleDisconnectCommand(s, time.Now())
	if m.queue.Len() != 0 {
		t.Fatal("first disconnect did not remove the session")
	}

	// A repeated command must be a no-op and must not panic or re-touch state.
	m.handleDisconnectCommand(s, time.Now())
	if _, present := m.cleaned[s]; !present {
		t.Fatal("session was not recorded as cleaned")
	}
}

// TestEvictUnknownSessionIsHarmless verifies cleanup for a session that is in
// neither queue nor a room does not mutate anything.
func TestEvictUnknownSessionIsHarmless(t *testing.T) {
	m := newIdleMatchmaker(WithRoomSize(4))
	s := &adler.Session{}

	m.HandleSessionDisconnect(s)
	if m.evictSession(s, time.Now()) {
		t.Fatal("evicting an unknown session should report no state change")
	}
	if m.queue.Len() != 0 || m.waitQueue.Len() != 0 {
		t.Fatal("unknown-session cleanup mutated a queue")
	}

	// The full command-handling path is what records the session as cleaned.
	m.handleDisconnectCommand(s, time.Now())
	if _, present := m.cleaned[s]; !present {
		t.Fatal("unknown session should be marked cleaned after its command runs")
	}
}
