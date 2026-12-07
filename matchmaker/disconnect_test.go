package matchmaking_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/catalinfl/adler"
	matchmaking "github.com/catalinfl/adler/matchmaker"
	"github.com/lxzan/gws"
	"google.golang.org/protobuf/proto"
)

// dialBufferedWS dials a client whose inbound event channel is larger than the
// shared test helper's, so fast event bursts (queue_joined followed immediately
// by match_found across many clients) cannot stall the gws read loop.
func dialBufferedWS(t *testing.T, url string) *wsClient {
	t.Helper()
	handler := &testEventHandler{
		msgs: make(chan *gws.Message, 256),
		errc: make(chan struct{}),
	}
	conn, _, err := gws.NewClient(handler, &gws.ClientOption{Addr: url})
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	go conn.ReadLoop()
	return &wsClient{conn: conn, handler: handler}
}

// setupDisconnectServer wires the matchmaker into Adler's connect and disconnect
// lifecycle hooks over a real WebSocket endpoint. Every disconnect is reported to
// the matchmaker so queue and room cleanup can converge.
func setupDisconnectServer(t *testing.T, opts ...matchmaking.MatchmakingOption) (*adler.Adler, *httptest.Server, *matchmaking.Matchmaker, chan *adler.Session) {
	t.Helper()

	a := adler.New(
		adler.WithDispatchAsync(true),
		// A generous outbound buffer keeps queue_joined and the immediately
		// following match_found from being dropped while the test client is
		// still draining earlier frames.
		adler.WithMessageBufferSize(256),
	)
	mm := matchmaking.NewMatchmaker(a, opts...)
	sessions := make(chan *adler.Session, 32)

	a.HandleConnect(func(s *adler.Session) {
		if err := mm.AddToQueue(s); err != nil {
			t.Errorf("add to queue: %v", err)
		}
		sessions <- s
	})
	a.HandleDisconnect(func(s *adler.Session) {
		// Errors are retried internally by the matchmaker; the returned error only
		// signals delayed command acceptance.
		_ = mm.HandleSessionDisconnect(s)
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(mm.Close)

	return a, srv, mm, sessions
}

func waitFor(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

// waitNextMatchRoomID reads events until the next match_found arrives, skipping
// any intervening queue_joined / promoted events (for example the event emitted
// when a survivor is requeued after its room dissolves).
func waitNextMatchRoomID(t *testing.T, c *wsClient) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		timeout := time.Until(deadline)
		if timeout <= 0 {
			t.Fatal("timed out waiting for match_found")
		}
		evt := waitQueueEvent(t, c)
		if evt.Payload.MatchFound != nil {
			if evt.Payload.MatchFound.RoomId == "" {
				t.Fatal("match_found event did not include a room_id")
			}
			return evt.Payload.MatchFound.RoomId
		}
	}
}

// waitNextQueueJoined reads events until a queue_joined arrives, skipping any
// other event types that may already be buffered ahead of it.
func waitNextQueueJoined(t *testing.T, c *wsClient) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		timeout := time.Until(deadline)
		if timeout <= 0 {
			t.Fatal("timed out waiting for queue_joined")
		}
		evt := waitQueueEvent(t, c)
		if evt.Payload.QueueJoined != nil {
			return
		}
	}
}

// assertNoMoreEvents fails if another event arrives within the grace window.
func assertNoMoreEvents(t *testing.T, c *wsClient) {
	t.Helper()
	if op, _, err := c.readServerMessage(300 * time.Millisecond); err == nil {
		t.Fatalf("received an unexpected duplicate event opcode=%v", op)
	}
}

// TestDisconnectInMainQueueLeavesNoGhostPlayer verifies that a player
// disconnecting while queued is removed so later players are matched into a room
// that contains only live sessions.
func TestDisconnectInMainQueueLeavesNoGhostPlayer(t *testing.T) {
	a, srv, _, sessions := setupDisconnectServer(t, matchmaking.WithRoomSize(2))

	c1 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=1")
	c2 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=2")
	s1 := waitSession(t, sessions, "missing session 1")
	_ = waitSession(t, sessions, "missing session 2")

	// The two players form a room immediately. Consume both queued events up to
	// and including the match_found so no stale frame interferes with later reads.
	roomID1 := waitNextMatchRoomID(t, c1)
	roomID2 := waitNextMatchRoomID(t, c2)
	if roomID1 != roomID2 {
		t.Fatalf("initial match room mismatch: %q vs %q", roomID1, roomID2)
	}

	if err := c1.Close(); err != nil {
		t.Fatalf("close first connection: %v", err)
	}
	waitFor(t, func() bool { return s1.IsClosed() }, "session 1 never closed")

	// The survivor's dissolved room leaves it requeued. Wait for its
	// queue_joined event, skipping the earlier match_found already buffered.
	waitNextQueueJoined(t, c2)

	// A third player now joins; together with the still-connected player 2 they
	// must form a full room of two live players.
	c3 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=3")
	defer c3.Close()
	_ = waitSession(t, sessions, "missing session 3")

	roomID2 = waitNextMatchRoomID(t, c2)
	roomID3 := waitNextMatchRoomID(t, c3)
	if roomID2 != roomID3 {
		t.Fatalf("live players matched into different rooms: %q vs %q", roomID2, roomID3)
	}

	room, err := a.Room(roomID2)
	if err != nil {
		t.Fatalf("room lookup: %v", err)
	}
	if got := room.Len(); got != 2 {
		t.Fatalf("room contains a ghost player: got=%d want=2", got)
	}
	for _, member := range room.Sessions() {
		if member == s1 {
			t.Fatal("disconnected session is still a member of the matched room")
		}
	}
}

// TestDisconnectInWaitingQueueDoesNotBlockPromotion verifies that a waiting
// player who disconnects is dropped instead of being promoted into a main-queue
// slot it can no longer use.
func TestDisconnectInWaitingQueueDoesNotBlockPromotion(t *testing.T) {
	_, srv, _, sessions := setupDisconnectServer(t,
		matchmaking.WithRoomSize(10),
		matchmaking.WithQueueLength(2),
	)

	conns := make([]*wsClient, 0, 4)
	for i := 1; i <= 4; i++ {
		c := dialBufferedWS(t, wsURL(srv.URL)+"?cid="+fmt.Sprintf("%d", i))
		conns = append(conns, c)
		defer c.Close()
	}

	queued := make([]*adler.Session, 0, 4)
	for range 4 {
		queued = append(queued, waitSession(t, sessions, "missing session"))
	}

	// First two go to the main queue, the next two to the waiting queue.
	for i := 0; i < 2; i++ {
		if evt := waitQueueEvent(t, conns[i]); evt.Payload.QueueJoined == nil {
			t.Fatalf("player %d expected QueueJoined, got %#v", i+1, evt)
		}
	}
	for i := 2; i < 4; i++ {
		if evt := waitQueueEvent(t, conns[i]); evt.Payload.WaitQueueJoined == nil {
			t.Fatalf("player %d expected WaitQueueJoined, got %#v", i+1, evt)
		}
	}

	// Player 3 is the head of the waiting queue. Disconnect it, then free a
	// main-queue slot by disconnecting player 1. Player 4 must be promoted and
	// the dead player 3 must never occupy the freed slot.
	if err := conns[2].Close(); err != nil {
		t.Fatalf("close waiting player: %v", err)
	}
	waitFor(t, func() bool { return queued[2].IsClosed() }, "waiting session never closed")

	if err := conns[0].Close(); err != nil {
		t.Fatalf("close main-queue player: %v", err)
	}
	waitFor(t, func() bool { return queued[0].IsClosed() }, "main session never closed")

	evt := waitQueueEvent(t, conns[3])
	if evt.Payload.PromotedToQueue == nil {
		t.Fatalf("live waiting player expected PromotedToQueue, got %#v", evt)
	}
}

// TestDisconnectAfterMatchFoundDissolvesRoom verifies the match/disconnect race:
// after MatchFound, disconnecting one player of a full room removes it, deletes
// the now-unviable room, and requeues the surviving live player.
func TestDisconnectAfterMatchFoundDissolvesRoom(t *testing.T) {
	a, srv, _, sessions := setupDisconnectServer(t, matchmaking.WithRoomSize(2))

	c1 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=1")
	c2 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=2")
	defer c2.Close()

	s1 := waitSession(t, sessions, "missing session 1")
	s2 := waitSession(t, sessions, "missing session 2")

	roomID1 := waitNextMatchRoomID(t, c1)
	roomID2 := waitNextMatchRoomID(t, c2)
	if roomID1 != roomID2 {
		t.Fatalf("players were not matched together: %q vs %q", roomID1, roomID2)
	}

	// Disconnect immediately after MatchFound: the room only had the minimum
	// number of players, so it must be dissolved and the survivor requeued.
	if err := c1.Close(); err != nil {
		t.Fatalf("close matched player: %v", err)
	}
	waitFor(t, func() bool { return s1.IsClosed() }, "matched session never closed")

	// The survivor receives a fresh queue_joined for the requeue. The earlier
	// match_found may still be buffered, so skip ahead to the queue_joined event.
	waitNextQueueJoined(t, c2)

	// The dissolved room must be gone and never reused.
	waitFor(t, func() bool {
		_, err := a.Room(roomID1)
		return err != nil
	}, "dissolved room was not removed")

	if status, _ := s1.GetString("__matchmaking_queue_status"); status != "left" {
		t.Fatalf("disconnected player status: got=%q want=left", status)
	}
	if s2.Room() != nil {
		t.Fatalf("survivor still references the dissolved room: %v", s2.Room())
	}

	// A new player matches the requeued survivor into a brand-new room.
	c3 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=3")
	defer c3.Close()
	_ = waitSession(t, sessions, "missing session 3")

	newRoomSurvivor := waitNextMatchRoomID(t, c2)
	newRoomJoiner := waitNextMatchRoomID(t, c3)
	if newRoomSurvivor != newRoomJoiner {
		t.Fatalf("requeued survivor matched into different room: %q vs %q", newRoomSurvivor, newRoomJoiner)
	}
	if newRoomSurvivor == roomID1 {
		t.Fatal("the dissolved room id was reused for a new match")
	}

	newRoom, err := a.Room(newRoomSurvivor)
	if err != nil {
		t.Fatalf("new room lookup: %v", err)
	}
	if got := newRoom.Len(); got != 2 {
		t.Fatalf("new room size: got=%d want=2", got)
	}
	for _, member := range newRoom.Sessions() {
		if member == s1 {
			t.Fatal("a disconnected player was carried into the new room")
		}
	}
}

// TestRoomSurvivesWhenEnoughPlayersRemain verifies that a room is only dissolved
// when it drops below the minimum viable size; a room still at or above the
// minimum keeps its remaining players.
func TestRoomSurvivesWhenEnoughPlayersRemain(t *testing.T) {
	a, srv, _, sessions := setupDisconnectServer(t,
		matchmaking.WithRoomSize(3),
		matchmaking.WithMinRoomSize(2),
		// A long partial-room timeout forces the room to wait for all three
		// players instead of forming a two-player partial room immediately.
		matchmaking.WithPartialRoomTimeout(time.Hour),
	)

	conns := make([]*wsClient, 0, 3)
	for i := 1; i <= 3; i++ {
		c := dialBufferedWS(t, wsURL(srv.URL)+"?cid="+fmt.Sprintf("%d", i))
		conns = append(conns, c)
		defer c.Close()
	}
	matched := make([]*adler.Session, 0, 3)
	for range 3 {
		matched = append(matched, waitSession(t, sessions, "missing session"))
	}

	roomID := waitNextMatchRoomID(t, conns[0])
	for i := 1; i < 3; i++ {
		if rid := waitNextMatchRoomID(t, conns[i]); rid != roomID {
			t.Fatalf("player %d room mismatch: %q vs %q", i+1, rid, roomID)
		}
	}

	room, err := a.Room(roomID)
	if err != nil {
		t.Fatalf("room lookup: %v", err)
	}

	if err := conns[0].Close(); err != nil {
		t.Fatalf("close one of three players: %v", err)
	}
	waitFor(t, func() bool { return matched[0].IsClosed() }, "session never closed")

	// Two players remain, meeting MinRoomSize=2, so the room stays alive.
	waitFor(t, func() bool { return room.Len() == 2 }, "room did not drop to two players")
	if _, err := a.Room(roomID); err != nil {
		t.Fatalf("viable room was removed: %v", err)
	}
	for _, survivor := range matched[1:] {
		if survivor.Room() != room {
			t.Fatal("survivor was detached from a still-viable room")
		}
	}
}

// TestRepeatedDisconnectIsIdempotent verifies that duplicate disconnect triggers
// never cause duplicate removals or events and never requeue a matched player.
func TestRepeatedDisconnectIsIdempotent(t *testing.T) {
	_, srv, mm, sessions := setupDisconnectServer(t, matchmaking.WithRoomSize(2))

	c1 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=1")
	c2 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=2")
	defer c2.Close()

	s1 := waitSession(t, sessions, "missing session 1")
	_ = waitSession(t, sessions, "missing session 2")

	roomID := waitNextMatchRoomID(t, c1)
	if rid := waitNextMatchRoomID(t, c2); rid != roomID {
		t.Fatalf("players not matched together: %q", rid)
	}

	if err := c1.Close(); err != nil {
		t.Fatalf("close matched player: %v", err)
	}
	waitFor(t, func() bool { return s1.IsClosed() }, "session never closed")

	// Fire several redundant disconnect reports concurrently and sequentially.
	done := make(chan struct{}, 5)
	for range 5 {
		go func() {
			_ = mm.HandleSessionDisconnect(s1)
			done <- struct{}{}
		}()
	}
	for range 5 {
		<-done
	}
	mm.HandleSessionDisconnect(s1)

	// The survivor must have received exactly one requeue event, not several.
	waitNextQueueJoined(t, c2)

	// No further event should arrive on the survivor connection.
	assertNoMoreEvents(t, c2)
}

// TestDisconnectRetriedOverRealConnection verifies the buffer-full retry
// contract on a real WebSocket. With a one-slot command buffer, disconnects
// that are rejected because the buffer is saturated are recorded and retried by
// the matchmaker, so every dropped player is eventually removed with no ghost.
func TestDisconnectRetriedOverRealConnection(t *testing.T) {
	a := adler.New(
		adler.WithDispatchAsync(true),
		adler.WithMessageBufferSize(256),
	)
	mm := matchmaking.NewMatchmaker(a,
		matchmaking.WithRoomSize(2),
		matchmaking.WithCommandBuffer(1),
	)
	t.Cleanup(mm.Close)
	sessions := make(chan *adler.Session, 32)

	a.HandleConnect(func(s *adler.Session) {
		_ = mm.AddToQueue(s)
		sessions <- s
	})
	a.HandleDisconnect(func(s *adler.Session) {
		// Ignore ErrMatchmakerBusy here deliberately: the matchmaker must retry
		// internally until the cleanup is accepted.
		_ = mm.HandleSessionDisconnect(s)
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))
	defer srv.Close()

	// Build many matched pairs and tear them all down. With a single command
	// slot, disconnect commands are guaranteed to encounter a saturated buffer
	// at least some of the time, exercising the retry path repeatedly.
	const pairs = 8
	closedSessions := make([]*adler.Session, 0, pairs*2)
	conns := make([]*wsClient, 0, pairs*2)

	for i := 0; i < pairs; i++ {
		c1 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=a"+fmt.Sprintf("%d", i))
		c2 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=b"+fmt.Sprintf("%d", i))
		conns = append(conns, c1, c2)
		s1 := waitSession(t, sessions, "missing session a")
		s2 := waitSession(t, sessions, "missing session b")
		roomID := waitNextMatchRoomID(t, c1)
		if rid := waitNextMatchRoomID(t, c2); rid != roomID {
			t.Fatalf("pair %d not matched together", i)
		}
		closedSessions = append(closedSessions, s1, s2)
	}

	for _, c := range conns {
		if err := c.Close(); err != nil {
			t.Fatalf("close connection: %v", err)
		}
	}

	// Despite the saturated command buffer, every disconnected session must
	// converge to "left" and detach from any room.
	waitFor(t, func() bool {
		for _, s := range closedSessions {
			if status, _ := s.GetString("__matchmaking_queue_status"); status != "left" {
				return false
			}
			if s.Room() != nil {
				return false
			}
		}
		return true
	}, "a buffer-rejected disconnect was not retried and left matchmaking state behind")

	// No pending cleanup may remain once the system settles.
	waitFor(t, func() bool { return mm.PendingCleanups() == 0 },
		"retry loop left pending disconnect cleanups")
}

// TestDisconnectRequeuePreservesProtobufFormat verifies that the dissolution and
// requeue flow still emits protobuf binary frames when the server uses Protobuf.
func TestDisconnectRequeuePreservesProtobufFormat(t *testing.T) {
	a := adler.New(
		adler.WithDispatchAsync(true),
		adler.WithMessageBufferSize(256),
		adler.WithProtocol(adler.Protobuf),
	)
	mm := matchmaking.NewMatchmaker(a, matchmaking.WithRoomSize(2))
	t.Cleanup(mm.Close)
	sessions := make(chan *adler.Session, 8)

	a.HandleConnect(func(s *adler.Session) {
		_ = mm.AddToQueue(s)
		sessions <- s
	})
	a.HandleDisconnect(func(s *adler.Session) {
		_ = mm.HandleSessionDisconnect(s)
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = a.HandleRequest(w, r)
	}))
	defer srv.Close()

	c1 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=1")
	c2 := dialBufferedWS(t, wsURL(srv.URL)+"?cid=2")
	defer c2.Close()

	s1 := waitSession(t, sessions, "missing session 1")
	_ = waitSession(t, sessions, "missing session 2")

	// queue_joined then match_found, both as binary protobuf.
	if evt := waitQueueEventProtobuf(t, c1); evt.GetQueueJoined() == nil {
		t.Fatalf("expected protobuf QueueJoined: %T", evt.Payload)
	}
	match1 := waitQueueEventProtobuf(t, c1)
	if match1.GetMatchFound() == nil {
		t.Fatalf("expected protobuf MatchFound: %T", match1.Payload)
	}
	roomID := match1.GetMatchFound().GetRoomId()

	if evt := waitQueueEventProtobuf(t, c2); evt.GetQueueJoined() == nil {
		t.Fatalf("expected protobuf QueueJoined: %T", evt.Payload)
	}
	if match2 := waitQueueEventProtobuf(t, c2); match2.GetMatchFound() == nil || match2.GetMatchFound().GetRoomId() != roomID {
		t.Fatalf("unexpected second match event: %#v", match2)
	}

	if err := c1.Close(); err != nil {
		t.Fatalf("close matched player: %v", err)
	}
	waitFor(t, func() bool { return s1.IsClosed() }, "session never closed")

	requeue := waitQueueEventProtobuf(t, c2)
	if requeue.GetQueueJoined() == nil {
		t.Fatalf("survivor expected protobuf QueueJoined on requeue: %T", requeue.Payload)
	}

	waitFor(t, func() bool {
		_, err := a.Room(roomID)
		return err != nil
	}, "dissolved protobuf room was not removed")

	// Confirm the wire format really was binary protobuf rather than JSON text.
	if data, err := proto.Marshal(requeue); err != nil || len(data) == 0 {
		t.Fatalf("requeue event was not a marshalable protobuf message: %v", err)
	}
}

// drainingClient continuously reads frames in the background so server bursts
// cannot back up the per-session outbound buffer. It records every queue event
// for later assertions.
type drainingClient struct {
	*wsClient
	events chan queueEvent
	stop   chan struct{}
}

func newDrainingClient(t *testing.T, url string) *drainingClient {
	t.Helper()
	c := dialBufferedWS(t, url)
	d := &drainingClient{
		wsClient: c,
		events:   make(chan queueEvent, 256),
		stop:     make(chan struct{}),
	}
	go func() {
		for {
			select {
			case <-d.stop:
				return
			default:
			}
			op, payload, err := c.readServerMessage(100 * time.Millisecond)
			if err != nil {
				return
			}
			if op != gws.OpcodeText {
				continue
			}
			var evt queueEvent
			if jsonErr := json.Unmarshal(payload, &evt); jsonErr == nil {
				select {
				case d.events <- evt:
				case <-d.stop:
					return
				}
			}
		}
	}()
	return d
}

func (d *drainingClient) halt() {
	close(d.stop)
}

// nextMatchRoomID returns the room id of the next match_found seen by this
// client, blocking until it arrives.
func (d *drainingClient) nextMatchRoomID(t *testing.T) string {
	t.Helper()
	for {
		select {
		case evt := <-d.events:
			if evt.Payload.MatchFound != nil && evt.Payload.MatchFound.RoomId != "" {
				return evt.Payload.MatchFound.RoomId
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for match_found on draining client")
		}
	}
}

// sawRequeue reports whether this client observed a queue_joined event after the
// given point, draining any remaining events first.
func (d *drainingClient) sawQueueJoined() bool {
	for {
		select {
		case evt := <-d.events:
			if evt.Payload.QueueJoined != nil {
				return true
			}
		default:
			return false
		}
	}
}

// TestDisconnectStressLeavesNoGhosts runs many independent match/disconnect
// cycles. Each cycle builds a fresh room, disconnects every member, and asserts
// the room is destroyed and no disconnected session retains matchmaking state.
func TestDisconnectStressLeavesNoGhosts(t *testing.T) {
	a, srv, _, sessions := setupDisconnectServer(t, matchmaking.WithRoomSize(2))

	const cycles = 10
	for cycle := 0; cycle < cycles; cycle++ {
		c1 := newDrainingClient(t, wsURL(srv.URL)+"?cid=a"+fmt.Sprintf("%d", cycle))
		c2 := newDrainingClient(t, wsURL(srv.URL)+"?cid=b"+fmt.Sprintf("%d", cycle))

		s1 := waitSession(t, sessions, "missing session a")
		s2 := waitSession(t, sessions, "missing session b")

		roomID1 := c1.nextMatchRoomID(t)
		roomID2 := c2.nextMatchRoomID(t)
		if roomID1 != roomID2 {
			t.Fatalf("cycle %d pair not matched together: %q vs %q", cycle, roomID1, roomID2)
		}

		if _, err := a.Room(roomID1); err != nil {
			t.Fatalf("cycle %d expected the new room to be registered: %v", cycle, err)
		}

		// Disconnect both members; the room must converge to deletion.
		if err := c1.Close(); err != nil {
			t.Fatalf("close first member: %v", err)
		}
		if err := c2.Close(); err != nil {
			t.Fatalf("close second member: %v", err)
		}
		c1.halt()
		c2.halt()

		waitFor(t, func() bool { return s1.IsClosed() && s2.IsClosed() },
			fmt.Sprintf("cycle %d sessions did not close", cycle))
		waitFor(t, func() bool {
			if _, err := a.Room(roomID1); err == nil {
				return false
			}
			return s1.Room() == nil && s2.Room() == nil
		}, fmt.Sprintf("cycle %d room was not cleaned up", cycle))

		// A session may be requeued (queued) in the same window its own
		// disconnect command is still draining; wait for the status to settle.
		waitFor(t, func() bool {
			for _, s := range []*adler.Session{s1, s2} {
				if status, _ := s.GetString("__matchmaking_queue_status"); status != "left" {
					return false
				}
			}
			return true
		}, fmt.Sprintf("cycle %d disconnected sessions did not settle to left", cycle))
	}
}
