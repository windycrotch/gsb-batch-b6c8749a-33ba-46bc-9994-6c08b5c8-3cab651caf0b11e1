package main

// Local, deterministic coverage for the two intertwined links of the lobby:
//   - player identity replacement (LOGIN+nonce takeover, alive-reply rejection,
//     stale-cleanup guards, room inheritance), and
//   - game room lifecycle convergence (host leave / relay GameClosed / idle
//     sweep -> one terminal state, idempotent duplicate closes, same-name
//     instance safety, broadcast/query consistency).
//
// All tests drive the real Server entry points and the real packet protocol
// through FakeConn (the same harness as server_test.go); no external IRC,
// MySQL or relay is involved.

import (
	"container/list"
	"strconv"
	"testing"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
)

// rlHarness bundles a Server with its fake client connections.
type rlHarness struct {
	t      *testing.T
	server *Server
	conns  []FakeConn
}

func rlNewHarness(t *testing.T, n int) *rlHarness {
	t.Helper()
	accepting := make(chan ReadWriteCloserWithIp, 64)
	conns := make([]FakeConn, n)
	for i := range conns {
		conns[i] = NewFakeConn(nil)
		accepting <- conns[i]
	}
	s := &Server{
		acceptedConnections:     accepting,
		shutdownServer:          make(chan bool),
		serverHasShutdown:       make(chan bool),
		clients:                 list.New(),
		games:                   list.New(),
		user_db:                 NewInMemoryDb(),
		gameInitialPingTimeout:  10 * time.Second,
		gamePingTimeout:         30 * time.Second,
		pingCycleTime:           15 * time.Second,
		clientSendingTimeout:    2 * time.Minute,
		clientForgetTimeout:     5 * time.Minute,
		gameIdleTimeout:         time.Hour,
		replacementProbeTimeout: 100 * time.Millisecond,
		announceDelay:           5 * time.Millisecond,
		irc:                     NewIRCBridgerChannels(),
		relay:                   rlFakeRelay{},
		relay_address:           AddressPair{"127.0.0.1", "::1"},
		banned:                  list.New(),
	}
	go s.mainLoop()
	h := &rlHarness{t: t, server: s, conns: conns}
	t.Cleanup(func() {
		select {
		case <-s.serverHasShutdown:
		default:
			s.InitiateShutdown()
			<-s.serverHasShutdown
		}
		for _, c := range conns {
			c.Close()
		}
	})
	return h
}

type rlFakeRelay struct{}

func (rlFakeRelay) CreateGame(name, password string) bool { return true }
func (rlFakeRelay) RemoveGame(name string) bool           { return true }
func (rlFakeRelay) CloseConnection()                      {}

func (h *rlHarness) send(i int, data ...interface{}) {
	SendPacket(h.conns[i], data...)
}

func (h *rlHarness) read(i int, timeout time.Duration) *packet.Packet {
	if timeout <= 0 {
		return nil
	}
	select {
	case p := <-h.conns[i].Packets:
		return p
	case <-time.After(timeout):
		return nil
	}
}

func (h *rlHarness) waitCmd(i int, cmd string, timeout time.Duration) *packet.Packet {
	deadline := time.Now().Add(timeout)
	for {
		p := h.read(i, time.Until(deadline))
		if p == nil {
			h.t.Fatalf("conn %d: timed out after %v waiting for packet %q", i, timeout, cmd)
		}
		if len(p.RawData) > 0 && p.RawData[0] == cmd {
			return p
		}
	}
}

func (h *rlHarness) expectFields(i int, timeout time.Duration, want ...string) *packet.Packet {
	p := h.read(i, timeout)
	if p == nil {
		h.t.Fatalf("conn %d: no packet arrived; wanted %v", i, want)
	}
	if len(p.RawData) != len(want) {
		h.t.Fatalf("conn %d: packet fields %v have length %d, want %v (length %d)",
			i, p.RawData, len(p.RawData), want, len(want))
	}
	for k := range want {
		if p.RawData[k] != want[k] {
			h.t.Fatalf("conn %d: field %d is %q, want %q; full packet: %v",
				i, k, p.RawData[k], want[k], p.RawData)
		}
	}
	return p
}

func (h *rlHarness) drain(i int) {
	for {
		select {
		case <-h.conns[i].Packets:
		default:
			return
		}
	}
}

// collectCommands reads every packet command that arrives during dur and
// returns the command names in arrival order.
func (h *rlHarness) collectCommands(i int, dur time.Duration) []string {
	var cmds []string
	deadline := time.Now().Add(dur)
	for {
		p := h.read(i, time.Until(deadline))
		if p == nil {
			return cmds
		}
		if len(p.RawData) > 0 {
			cmds = append(cmds, p.RawData[0])
		}
	}
}

func rlEventually(t *testing.T, timeout, interval time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

// loginAnon performs a complete BUILD21 anonymous LOGIN with an explicit
// nonce (the identity link used by reconnecting clients).
func (h *rlHarness) loginAnon(i int, name, nonce string) {
	h.t.Helper()
	h.send(i, "LOGIN", BUILD21, name, "build-16", false, nonce)
	h.expectFields(i, 3*time.Second, "LOGIN", name, "UNREGISTERED")
	h.waitCmd(i, "TIME", 3*time.Second)
}

// loginReplacement sends the LOGIN that initiates a nonce-based replacement;
// the success LOGIN is only delivered after the probe verdict.
func (h *rlHarness) loginReplacement(i int, name, nonce string) {
	h.t.Helper()
	h.send(i, "LOGIN", BUILD21, name, "build-16", false, nonce)
}

func (h *rlHarness) settle() {
	h.t.Helper()
	time.Sleep(80 * time.Millisecond)
}

func (h *rlHarness) countNamedGameClients(name string) int {
	h.server.mu.Lock()
	defer h.server.mu.Unlock()
	n := 0
	for e := h.server.clients.Front(); e != nil; e = e.Next() {
		c := e.Value.(*Client)
		if c.Name() == name && c.Permissions() != IRC {
			n++
		}
	}
	return n
}

type rlClientRow struct {
	Name, Build, Game, Perm string
}

// queryClients sends CLIENTS from conn i and returns the parsed BUILD21 rows,
// skipping asynchronous CLIENTS_UPDATE broadcasts queued ahead of the reply.
func (h *rlHarness) queryClients(i int) []rlClientRow {
	h.t.Helper()
	h.drain(i)
	h.send(i, "CLIENTS")
	for {
		p := h.waitCmd(i, "CLIENTS", 3*time.Second)
		if len(p.RawData) < 2 {
			continue
		}
		n, err := strconv.Atoi(p.RawData[1])
		if err != nil || len(p.RawData) != 2+4*n {
			h.t.Fatalf("unexpected CLIENTS packet for BUILD21 requester: %v", p.RawData)
		}
		rows := make([]rlClientRow, 0, n)
		for k := 0; k < n; k++ {
			b := 2 + 4*k
			rows = append(rows, rlClientRow{
				Name: p.RawData[b], Build: p.RawData[b+1],
				Game: p.RawData[b+2], Perm: p.RawData[b+3],
			})
		}
		return rows
	}
}

type rlGameRow struct {
	Name, Build, Status string
}

func (h *rlHarness) queryGames(i int) []rlGameRow {
	h.t.Helper()
	h.drain(i)
	h.send(i, "GAMES")
	for {
		p := h.waitCmd(i, "GAMES", 3*time.Second)
		if len(p.RawData) < 2 {
			continue
		}
		n, err := strconv.Atoi(p.RawData[1])
		if err != nil || len(p.RawData) != 2+3*n {
			h.t.Fatalf("unexpected GAMES packet: %v", p.RawData)
		}
		rows := make([]rlGameRow, 0, n)
		for k := 0; k < n; k++ {
			b := 2 + 3*k
			rows = append(rows, rlGameRow{Name: p.RawData[b], Build: p.RawData[b+1], Status: p.RawData[b+2]})
		}
		return rows
	}
}

func rlFindClientRow(rows []rlClientRow, name string) *rlClientRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

func rlFindGameRow(rows []rlGameRow, name string) *rlGameRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

// assertListsConsistent verifies the A6 invariant: every client row's room
// field names a game that is present in the game list.
func rlAssertListsConsistent(t *testing.T, clients []rlClientRow, games []rlGameRow) {
	t.Helper()
	for _, c := range clients {
		if c.Game == "" {
			continue
		}
		if rlFindGameRow(games, c.Game) == nil {
			t.Errorf("client %q reports room %q which is absent from GAMES list %v", c.Name, c.Game, games)
		}
	}
}

// openRelayGame makes the given (logged-in host) connection open a BUILD21
// relay game and waits for the host's GAME_OPEN reply.
func (h *rlHarness) openRelayGame(hostConn int, name string) *Game {
	h.t.Helper()
	h.send(hostConn, "GAME_OPEN", name)
	h.waitCmd(hostConn, "GAME_OPEN", 3*time.Second)
	rlEventually(h.t, 2*time.Second, 5*time.Millisecond, func() bool {
		return h.server.HasGame(name) != nil
	}, "game "+name+" to appear")
	return h.server.HasGame(name)
}

func (h *rlHarness) joinRelayGame(conn int, name string) {
	h.t.Helper()
	// Drop announcement/update packets queued before the join reply.
	h.drain(conn)
	h.send(conn, "GAME_CONNECT", name)
	p := h.waitCmd(conn, "GAME_CONNECT", 3*time.Second)
	want := []string{"GAME_CONNECT", "127.0.0.1", "true", "::1"}
	if len(p.RawData) != len(want) {
		h.t.Fatalf("conn %d: GAME_CONNECT fields %v, want %v", conn, p.RawData, want)
	}
	for k := range want {
		if p.RawData[k] != want[k] {
			h.t.Fatalf("conn %d: GAME_CONNECT field %d = %q, want %q (full %v)",
				conn, k, p.RawData[k], want[k], p.RawData)
		}
	}
}

// ---------------------------------------------------------------------------
// A1: same-identity reconnect while the old connection is unresponsive to the
// fast probe -> the new connection takes over, inherits the room and the
// lobby shows exactly one entry for the identity.
// ---------------------------------------------------------------------------

func TestRLReplacementTakeoverInheritsRoom(t *testing.T) {
	h := rlNewHarness(t, 4)
	const nonce = "shared-nonce-bert"

	h.loginAnon(0, "bert", nonce)          // old connection (host)
	h.loginAnon(2, "ernie", "nonce-ernie") // quiet observer
	h.loginAnon(3, "carol", "nonce-carol") // room mate
	h.settle()

	game := h.openRelayGame(0, "room-alpha")
	h.server.GameConnected("room-alpha") // relay confirms host connected -> SETUP
	h.joinRelayGame(3, "room-alpha")
	h.settle()
	for i := range h.conns {
		h.drain(i)
	}

	// New connection logs in with the identical identity and nonce.
	h.loginReplacement(1, "bert", nonce)

	// The old connection is probed; it does not answer.
	h.waitCmd(0, "PING", 3*time.Second)
	disc := h.waitCmd(0, "DISCONNECT", 3*time.Second)
	if len(disc.RawData) != 2 || disc.RawData[1] != "CLIENT_TIMEOUT" {
		t.Fatalf("old conn DISCONNECT packet wrong: %v", disc.RawData)
	}
	rlEventually(t, 3*time.Second, 5*time.Millisecond, h.conns[0].GotClosed, "old connection closed")

	// The successor receives the login success and the server time.
	h.expectFields(1, 3*time.Second, "LOGIN", "bert", "UNREGISTERED")
	h.waitCmd(1, "TIME", 3*time.Second)
	h.settle()

	// Server-side final state: exactly one bert, connected, owning the room.
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected exactly 1 client named bert, got %d", n)
	}
	if h.conns[1].GotClosed() {
		t.Fatal("the replacement connection must not be closed")
	}
	bc := h.server.HasClient("bert")
	if bc == nil || bc.State() != CONNECTED {
		t.Fatalf("successor bert missing or not connected: %+v", bc)
	}
	if bc.Game() != game || game.Name() != "room-alpha" {
		t.Fatalf("successor did not inherit room-alpha: got %+v (want %p)", bc.Game(), game)
	}

	// Acceptance is judged by what lobby clients actually receive.
	clients := h.queryClients(2)
	bertRow := rlFindClientRow(clients, "bert")
	if bertRow == nil {
		t.Fatalf("CLIENTS list has no bert: %+v", clients)
	}
	if bertRow.Game != "room-alpha" {
		t.Fatalf("bert CLIENTS row shows room %q, want room-alpha (full: %+v)", bertRow.Game, clients)
	}
	if n := countRowsNamed(clients, "bert"); n != 1 {
		t.Fatalf("CLIENTS list contains %d bert rows, want exactly 1", n)
	}
	carolRow := rlFindClientRow(clients, "carol")
	if carolRow == nil || carolRow.Game != "room-alpha" {
		t.Fatalf("carol row wrong: %+v", carolRow)
	}

	games := h.queryGames(2)
	gameRow := rlFindGameRow(games, "room-alpha")
	if gameRow == nil {
		t.Fatalf("GAMES list missing room-alpha: %+v", games)
	}
	if gameRow.Status != "SETUP" {
		t.Fatalf("room-alpha status = %q, want SETUP", gameRow.Status)
	}
	rlAssertListsConsistent(t, clients, games)
}

func countRowsNamed(rows []rlClientRow, name string) int {
	n := 0
	for _, r := range rows {
		if r.Name == name {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// A2: the old connection answers the fast probe -> the newcomer is rejected
// with CONNECTION_STILL_ALIVE and closed; the old player stays online and the
// list is unchanged.
// ---------------------------------------------------------------------------

func TestRLReplacementAliveReplyRejectsNewcomer(t *testing.T) {
	h := rlNewHarness(t, 3)
	const nonce = "nonce-bert-alive"
	// Generous probe window: the PONG verdict is delivered in milliseconds;
	// the long window only keeps the timer from racing the test under load.
	h.server.SetReplacementProbeInterval(5 * time.Second)

	h.loginAnon(0, "bert", nonce)
	h.loginAnon(2, "ernie", "nonce-ernie-2")
	h.settle()
	h.openRelayGame(0, "room-beta")
	h.server.GameConnected("room-beta")
	h.settle()
	h.drain(0)
	h.drain(2)

	h.loginReplacement(1, "bert", nonce)
	h.waitCmd(0, "PING", 3*time.Second)
	// Wait until the replacement relation is published before answering, so the
	// PONG is guaranteed to reach the verdict hook.
	old := h.server.HasClient("bert")
	rlEventually(t, 3*time.Second, 2*time.Millisecond, old.IsReplacementPending, "modern replacement relation published")
	// The old connection is alive and answers the probe.
	h.send(0, "PONG")

	h.expectFields(1, 3*time.Second, "ERROR", "LOGIN", "CONNECTION_STILL_ALIVE")
	rlEventually(t, 3*time.Second, 5*time.Millisecond, h.conns[1].GotClosed, "rejected newcomer closed")

	if h.conns[0].GotClosed() {
		t.Fatal("the answering old connection must stay open")
	}
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected exactly 1 bert after rejected replacement, got %d", n)
	}
	if old == nil || old.State() != CONNECTED {
		t.Fatalf("old bert must remain connected: %+v", old)
	}
	if old.Game() == nil || old.Game().Name() != "room-beta" {
		t.Fatalf("old bert must keep its room: %+v", old.Game())
	}

	h.settle()
	clients := h.queryClients(2)
	bertRow := rlFindClientRow(clients, "bert")
	if bertRow == nil || bertRow.Game != "room-beta" {
		t.Fatalf("lobby state changed after rejected replacement: %+v", clients)
	}
	if n := countRowsNamed(clients, "bert"); n != 1 {
		t.Fatalf("CLIENTS list has %d bert rows, want 1", n)
	}
	games := h.queryGames(2)
	if rlFindGameRow(games, "room-beta") == nil {
		t.Fatalf("room-beta vanished after rejected replacement: %+v", games)
	}
}

// ---------------------------------------------------------------------------
// A3: the three room-termination paths converge on the same terminal state.
// ---------------------------------------------------------------------------

func rlSetupRoomWithMate(t *testing.T, name string) *rlHarness {
	t.Helper()
	h := rlNewHarness(t, 3)
	h.loginAnon(0, "bert", "nonce-"+name+"-host")
	h.loginAnon(1, "carol", "nonce-"+name+"-mate")
	h.loginAnon(2, "ernie", "nonce-"+name+"-obs")
	h.settle()
	h.openRelayGame(0, name)
	h.server.GameConnected(name)
	h.joinRelayGame(1, name)
	h.settle()
	for i := range h.conns {
		h.drain(i)
	}
	return h
}

func TestRLRoomCloseRelayNotificationDetachesPlayers(t *testing.T) {
	h := rlSetupRoomWithMate(t, "room-relay")

	h.server.GameClosed("room-relay")
	h.waitCmd(2, "GAMES_UPDATE", 3*time.Second)
	h.waitCmd(2, "CLIENTS_UPDATE", 3*time.Second)

	if h.server.NrGames() != 0 || h.server.HasGame("room-relay") != nil {
		t.Fatal("room must be gone from the server list after GameClosed")
	}
	if h.server.HasClient("bert").Game() != nil || h.server.HasClient("carol").Game() != nil {
		t.Fatal("all remaining players must be detached from the closed room")
	}

	games := h.queryGames(2)
	if len(games) != 0 {
		t.Fatalf("GAMES list must be empty, got %+v", games)
	}
	clients := h.queryClients(2)
	for _, name := range []string{"bert", "carol"} {
		row := rlFindClientRow(clients, name)
		if row == nil {
			t.Fatalf("missing client %s in %+v", name, clients)
		}
		if row.Game != "" {
			t.Fatalf("client %s still shows closed room: %+v", name, row)
		}
	}
	rlAssertListsConsistent(t, clients, games)
}

func TestRLRoomCloseHostLeaveConverges(t *testing.T) {
	h := rlSetupRoomWithMate(t, "room-hostleave")

	// Host explicitly leaves the game over the protocol.
	h.send(0, "GAME_DISCONNECT")
	h.waitCmd(2, "GAMES_UPDATE", 3*time.Second)
	h.waitCmd(2, "CLIENTS_UPDATE", 3*time.Second)

	if h.server.NrGames() != 0 {
		t.Fatal("host leave must terminate the room")
	}
	games := h.queryGames(2)
	if len(games) != 0 {
		t.Fatalf("GAMES list must be empty after host leave: %+v", games)
	}
	clients := h.queryClients(2)
	for _, name := range []string{"bert", "carol"} {
		row := rlFindClientRow(clients, name)
		if row == nil || row.Game != "" {
			t.Fatalf("client %s must no longer show the room: row=%+v clients=%+v", name, row, clients)
		}
	}
	// The host itself stays in the lobby.
	if h.server.HasClient("bert") == nil || h.server.HasClient("bert").State() != CONNECTED {
		t.Fatal("host disconnecting from the game must keep the lobby connection")
	}
	rlAssertListsConsistent(t, clients, games)
}

func TestRLRoomIdleSweepConverges(t *testing.T) {
	h := rlSetupRoomWithMate(t, "room-idle")
	g := h.server.HasGame("room-idle")
	if g == nil {
		t.Fatal("room missing before idle sweep")
	}
	// Simulate a long period without activity.
	h.server.mu.Lock()
	g.timeLastActivity = time.Now().Add(-2 * time.Hour)
	h.server.mu.Unlock()

	if n := h.server.SweepIdleGames(time.Now()); n != 1 {
		t.Fatalf("idle sweep must reap exactly 1 room, got %d", n)
	}
	h.waitCmd(2, "GAMES_UPDATE", 3*time.Second)
	h.waitCmd(2, "CLIENTS_UPDATE", 3*time.Second)

	if h.server.NrGames() != 0 {
		t.Fatal("idle room must be removed")
	}
	games := h.queryGames(2)
	if len(games) != 0 {
		t.Fatalf("GAMES list must be empty after idle sweep: %+v", games)
	}
	clients := h.queryClients(2)
	for _, name := range []string{"bert", "carol"} {
		if row := rlFindClientRow(clients, name); row == nil || row.Game != "" {
			t.Fatalf("client %s must be detached after idle sweep: %+v", name, row)
		}
	}
}

// ---------------------------------------------------------------------------
// A4: duplicate close notifications/removals are idempotent; a stale removal of
// an old instance must not delete a different room reusing the same name.
// ---------------------------------------------------------------------------

func TestRLDuplicateCloseIdempotentAndSameNameInstanceSafe(t *testing.T) {
	h := rlNewHarness(t, 3)
	h.loginAnon(0, "bert", "nonce-dup-host")
	h.loginAnon(2, "ernie", "nonce-dup-obs")
	h.settle()
	g1 := h.openRelayGame(0, "dup-room")
	h.server.GameConnected("dup-room")
	h.settle()
	h.drain(2)

	// First close produces exactly one GAMES_UPDATE and one CLIENTS_UPDATE.
	h.server.GameClosed("dup-room")
	first := h.collectCommands(2, 250*time.Millisecond)
	if countCmd(first, "GAMES_UPDATE") != 1 {
		t.Fatalf("first close must broadcast exactly one GAMES_UPDATE, got %v", first)
	}
	if countCmd(first, "CLIENTS_UPDATE") != 1 {
		t.Fatalf("first close must broadcast exactly one CLIENTS_UPDATE, got %v", first)
	}

	// Repeated relay notifications and repeated pointer removal are no-ops.
	h.server.GameClosed("dup-room")
	h.server.GameClosed("dup-room")
	h.server.CloseGame(g1)
	second := h.collectCommands(2, 250*time.Millisecond)
	if len(second) != 0 {
		t.Fatalf("duplicate closes must not broadcast anything, got %v", second)
	}
	if h.server.NrGames() != 0 {
		t.Fatal("room should still be gone")
	}

	// A new instance reuses the same name.
	g2 := h.openRelayGame(0, "dup-room")
	if g2 == g1 {
		t.Fatal("recreated room must be a new instance")
	}
	h.server.GameConnected("dup-room")
	h.settle()
	h.drain(2)

	// A stale removal of the OLD pointer must not touch the new same-name room.
	if h.server.CloseGame(g1) {
		t.Fatal("removing an already removed instance must report no removal")
	}
	third := h.collectCommands(2, 250*time.Millisecond)
	if countCmd(third, "GAMES_UPDATE") != 0 {
		t.Fatalf("stale instance removal must not broadcast, got %v", third)
	}
	if h.server.HasGame("dup-room") != g2 || h.server.NrGames() != 1 {
		t.Fatal("the new same-name room must survive the stale removal")
	}
	games := h.queryGames(2)
	if row := rlFindGameRow(games, "dup-room"); row == nil {
		t.Fatalf("new same-name room missing from GAMES: %+v", games)
	}

	// Closing the current instance works once.
	h.server.GameClosed("dup-room")
	if h.server.NrGames() != 0 {
		t.Fatal("current instance must close on notification")
	}
}

func countCmd(cmds []string, want string) int {
	n := 0
	for _, c := range cmds {
		if c == want {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// A5 (deterministic interleaving): replacement completion and room closure
// cross in both orders. The final state must be consistent in either order.
// ---------------------------------------------------------------------------

func rlStartPendingReplacement(t *testing.T, h *rlHarness, oldConn, newConn int, name, nonce, room string) *Client {
	t.Helper()
	h.loginAnon(oldConn, name, nonce)
	h.loginAnon(2, "ernie", "nonce-interleave-obs")
	h.settle()
	h.openRelayGame(oldConn, room)
	h.settle()
	for i := range h.conns {
		h.drain(i)
	}
	h.loginReplacement(newConn, name, nonce)
	old := h.server.HasClient(name)
	rlEventually(t, 3*time.Second, 5*time.Millisecond, old.IsReplacementPending, "replacement relation established")
	h.waitCmd(oldConn, "PING", 3*time.Second)
	return old
}

func TestRLReplacementRoomCloseInterleaveCloseFirst(t *testing.T) {
	h := rlNewHarness(t, 3)
	h.server.SetReplacementProbeInterval(time.Hour) // keep the timer out of the deterministic sequence
	const room = "race-close-first"
	old := rlStartPendingReplacement(t, h, 0, 1, "bert", "nonce-race-1", room)
	g := h.server.HasGame(room)
	newc := old.PendingLogin()
	if newc == nil {
		t.Fatal("missing pending newcomer")
	}

	// Closure lands before the takeover completes.
	if !h.server.CloseGame(g) {
		t.Fatal("CloseGame should remove the room")
	}
	h.server.CompleteModernReplacement(old, newc)

	if h.server.NrGames() != 0 || h.server.HasGame(room) != nil {
		t.Fatal("closed room must stay absent")
	}
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected one bert, got %d", n)
	}
	bc := h.server.HasClient("bert")
	if bc == nil || bc.State() != CONNECTED || bc.Game() != nil {
		t.Fatalf("successor must be connected without the closed room: %+v", bc)
	}
	if h.conns[1].GotClosed() {
		t.Fatal("successor connection must not be kicked by the old cleanup")
	}
	h.settle()
	clients := h.queryClients(2)
	row := rlFindClientRow(clients, "bert")
	if row == nil || row.Game != "" {
		t.Fatalf("observer sees inconsistent bert row: %+v", row)
	}
	if games := h.queryGames(2); len(games) != 0 {
		t.Fatalf("GAMES must be empty: %+v", games)
	}
}

func TestRLReplacementRoomCloseInterleaveCompleteFirst(t *testing.T) {
	h := rlNewHarness(t, 3)
	h.server.SetReplacementProbeInterval(time.Hour)
	const room = "race-complete-first"
	old := rlStartPendingReplacement(t, h, 0, 1, "bert", "nonce-race-2", room)
	g := h.server.HasGame(room)
	newc := old.PendingLogin()
	if newc == nil {
		t.Fatal("missing pending newcomer")
	}

	// Takeover completes first and inherits the live room.
	h.server.CompleteModernReplacement(old, newc)
	bc := h.server.HasClient("bert")
	if bc == nil || bc.Game() != g {
		t.Fatalf("successor should inherit the room first: bc=%+v g=%p", bc, g)
	}
	if h.conns[1].GotClosed() {
		t.Fatal("successor must stay open")
	}

	// The room closes immediately afterwards; the successor must be detached.
	if !h.server.CloseGame(g) {
		t.Fatal("CloseGame should remove the inherited room")
	}
	bc = h.server.HasClient("bert")
	if bc == nil || bc.State() != CONNECTED || bc.Game() != nil {
		t.Fatalf("successor must survive closure with empty room: %+v", bc)
	}
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected one bert, got %d", n)
	}
	if h.conns[1].GotClosed() {
		t.Fatal("the replaced old connection's cleanup must not close the new connection")
	}
	h.settle()
	clients := h.queryClients(2)
	row := rlFindClientRow(clients, "bert")
	if row == nil || row.Game != "" {
		t.Fatalf("observer bert row must be empty after late closure: %+v", row)
	}
	games := h.queryGames(2)
	if len(games) != 0 {
		t.Fatalf("GAMES must be empty: %+v", games)
	}
	rlAssertListsConsistent(t, clients, games)
}

// A5/A6 through the real timer and packet path: closure is triggered while the
// replacement probe is outstanding and the old connection never answers. The
// final client/game lists must agree in either scheduling order.
func TestRLReplacementAndCloseInterleavePackets(t *testing.T) {
	h := rlNewHarness(t, 3) // default 100ms probe
	const room = "race-packet"
	h.loginAnon(0, "bert", "nonce-race-pkt")
	h.loginAnon(2, "ernie", "nonce-race-pkt-obs")
	h.settle()
	h.openRelayGame(0, room)
	h.server.GameConnected(room)
	h.settle()
	for i := range h.conns {
		h.drain(i)
	}

	h.loginReplacement(1, "bert", "nonce-race-pkt")
	h.waitCmd(0, "PING", 3*time.Second)
	// Close the room right in the middle of the replacement window.
	h.server.GameClosed(room)

	// Old connection is confirmed dead by the fast probe. The room closure
	// broadcast (GAMES_UPDATE/CLIENTS_UPDATE) may be queued ahead of the
	// disconnect notification, so wait for the command explicitly.
	disc := h.waitCmd(0, "DISCONNECT", 3*time.Second)
	if len(disc.RawData) != 2 || disc.RawData[1] != "CLIENT_TIMEOUT" {
		t.Fatalf("old conn DISCONNECT packet wrong: %v", disc.RawData)
	}
	rlEventually(t, 3*time.Second, 5*time.Millisecond, h.conns[0].GotClosed, "old conn closed")
	// New connection takes over without the closed room.
	h.expectFields(1, 3*time.Second, "LOGIN", "bert", "UNREGISTERED")
	h.waitCmd(1, "TIME", 3*time.Second)
	h.settle()

	if h.server.NrGames() != 0 {
		t.Fatal("room must be closed in the final state")
	}
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected one bert final, got %d", n)
	}
	bc := h.server.HasClient("bert")
	if bc == nil || bc.State() != CONNECTED || bc.Game() != nil {
		t.Fatalf("final successor state wrong: %+v", bc)
	}
	if h.conns[1].GotClosed() {
		t.Fatal("new connection must remain alive")
	}
	clients := h.queryClients(2)
	games := h.queryGames(2)
	row := rlFindClientRow(clients, "bert")
	if row == nil || row.Game != "" {
		t.Fatalf("final CLIENTS bert row inconsistent: %+v", row)
	}
	if len(games) != 0 {
		t.Fatalf("final GAMES must be empty: %+v", games)
	}
	rlAssertListsConsistent(t, clients, games)
}

// ---------------------------------------------------------------------------
// A7 legacy path: the old RELOGIN command flow still rejects a relogin when
// the old connection answers its probe (protocol fields unchanged).
// ---------------------------------------------------------------------------

func TestRLLegacyReloginAliveRejected(t *testing.T) {
	h := rlNewHarness(t, 3)
	h.server.SetReplacementProbeInterval(3 * time.Second)
	const nonce = "legacy-nonce-bert"

	h.loginAnon(0, "bert", nonce)
	h.loginAnon(2, "ernie", "nonce-legacy-obs")
	h.settle()
	h.drain(0)

	// Legacy RELOGIN frame carrying the same protocol/build/nonce as the
	// existing BUILD21 session.
	h.send(1, "RELOGIN", BUILD21, "bert", "build-16", false, nonce)
	h.waitCmd(0, "PING", 3*time.Second)
	old := h.server.HasClient("bert")
	rlEventually(t, 3*time.Second, 2*time.Millisecond, old.IsReplacementPending, "legacy replacement relation published")
	h.send(0, "PONG")

	h.expectFields(1, 3*time.Second, "ERROR", "RELOGIN", "CONNECTION_STILL_ALIVE")
	rlEventually(t, 3*time.Second, 5*time.Millisecond, h.conns[1].GotClosed, "legacy relogin conn closed")

	if h.conns[0].GotClosed() {
		t.Fatal("old connection must remain alive after answering")
	}
	if n := h.countNamedGameClients("bert"); n != 1 {
		t.Fatalf("expected one bert, got %d", n)
	}
	if old := h.server.HasClient("bert"); old == nil || old.State() != CONNECTED {
		t.Fatalf("old bert must stay connected: %+v", old)
	}
}
