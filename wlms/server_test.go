package main

import (
	"container/list"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"log"
	"testing"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
	. "gopkg.in/check.v1"
)

// Hook up gocheck into the gotest runner.
func Test(t *testing.T) { TestingT(t) }

const gcPacketTimeout = 3 * time.Second

func WriteDataToConnection(conn FakeConn, data ...string) {
	go func() {
		for _, d := range data {
			conn.Write([]byte(d))
			time.Sleep(10 * time.Millisecond)
		}
	}()
}

func SendPacket(f FakeConn, data ...interface{}) {
	f.ServerWriter().Write(packet.New(data...))
}

func ExpectClosed(c *C, f FakeConn) {
	c.Assert(f.GotClosed(), Equals, true)
}

type FakeRelay struct{}

func (r FakeRelay) CreateGame(name string, password string) bool { return true }
func (r FakeRelay) RemoveGame(name string) bool                  { return true }
func (r FakeRelay) CloseConnection()                             {}

func SetupServer(c *C, nClients int) (*Server, []FakeConn) {
	log.SetFlags(log.Lshortfile)
	db := NewInMemoryDb()
	db.AddUser("SirVer", "123456", SUPERUSER)
	db.AddUser("otto", "ottoiscool", REGISTERED)
	db.AddUser("inactive", "inactivepw", REGISTERED)
	db.SetAccountStatus("inactive", false, false)
	db.AddUser("deleted", "deletedpw", REGISTERED)
	db.SetAccountStatus("deleted", true, true)

	acceptingConnections := make(chan ReadWriteCloserWithIp, 20)
	cons := make([]FakeConn, nClients)
	for i := range cons {
		cons[i] = NewFakeConn(c)
		acceptingConnections <- cons[i]
	}

	// Not CreateServerUsing(): that resolves the own hostname and needs a running relay.
	server := &Server{
		acceptedConnections:    acceptingConnections,
		shutdownServer:         make(chan bool),
		serverHasShutdown:      make(chan bool),
		clients:                list.New(),
		games:                  list.New(),
		user_db:                db,
		gameInitialPingTimeout: time.Second * 10,
		gamePingTimeout:        time.Second * 30,
		pingCycleTime:          time.Second * 15,
		clientSendingTimeout:   time.Minute * 2,
		clientForgetTimeout:    time.Minute * 5,
		gameIdleTimeout:        7 * 24 * time.Hour,
		irc:                    NewIRCBridgerChannels(),
		relay:                  FakeRelay{},
		relay_address:          AddressPair{"127.0.0.1", "::1"},
		banned:                 list.New(),
	}
	server.gamePingerFactory = RealGamePingerFactory{server}
	// Fast announcement bookkeeping in tests; production keeps the 3s delay.
	server.SetAnnounceDelay(5 * time.Millisecond)
	go server.mainLoop()
	return server, cons
}

type Matching string

// ExpectPacket reads the next packet and checks its fields. The length check is
// non-fatal so a mismatch is reported like the original helper, but the field
// loop is bounded to avoid an index panic on a longer-than-expected packet.
func ExpectPacket(c *C, f FakeConn, expected ...interface{}) {
	timer := time.NewTimer(gcPacketTimeout)
	defer timer.Stop()
	select {
	case packet := <-f.Packets:
		c.Check(len(packet.RawData), Equals, len(expected))
		for i := 0; i < len(packet.RawData) && i < len(expected); i += 1 {
			switch expect := expected[i].(type) {
			case Matching:
				c.Check(packet.RawData[i], Matches, string(expect))
				continue
			default:
				c.Check(packet.RawData[i], Equals, expected[i])
			}
		}
	case <-timer.C:
		c.Errorf("No packet arrived, though we expected one.")
	}
}

func ExpectPacketForAll(c *C, clients []FakeConn, expected ...interface{}) {
	for _, client := range clients {
		ExpectPacket(c, client, expected...)
	}
}

// gcReadCmd reads packets until one with the given command arrives, skipping
// asynchronous update broadcasts. Fails the test on timeout.
func gcReadCmd(c *C, f FakeConn, cmd string) *packet.Packet {
	deadline := time.Now().Add(gcPacketTimeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.Fatalf("timed out waiting for packet %q", cmd)
			return nil
		}
		select {
		case p := <-f.Packets:
			if len(p.RawData) > 0 && p.RawData[0] == cmd {
				return p
			}
		case <-time.After(remaining):
			c.Fatalf("timed out waiting for packet %q", cmd)
			return nil
		}
	}
}

// gcExpectCmdFields waits for a command packet and checks all its fields.
func gcExpectCmdFields(c *C, f FakeConn, want ...string) *packet.Packet {
	cmd := want[0]
	p := gcReadCmd(c, f, cmd)
	if len(p.RawData) != len(want) {
		c.Fatalf("packet %v has %d fields, want %d (%v)", p.RawData, len(p.RawData), len(want), want)
	}
	for i := range want {
		if p.RawData[i] != want[i] {
			c.Fatalf("field %d of %s is %q, want %q (full packet %v)", i, cmd, p.RawData[i], want[i], p.RawData)
		}
	}
	return p
}

func gcDrain(f FakeConn) {
	for {
		select {
		case <-f.Packets:
		default:
			return
		}
	}
}

func gcSettle() {
	time.Sleep(80 * time.Millisecond)
}

func gcEventually(c *C, fn func() bool, msg string) {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.Fatalf("condition not met: %s", msg)
}

// Answers a PWD_CHALLENGE like the game client does: hex(sha1(challenge + hex(sha1(password)))).
func AnswerPasswordChallenge(c *C, f FakeConn, password string) {
	timer := time.NewTimer(gcPacketTimeout)
	defer timer.Stop()
	select {
	case pkg := <-f.Packets:
		c.Assert(pkg.RawData, HasLen, 2)
		c.Assert(pkg.RawData[0], Equals, "PWD_CHALLENGE")
		passwordHash := sha1.Sum([]byte(password))
		h := sha1.New()
		io.WriteString(h, pkg.RawData[1])
		io.WriteString(h, hex.EncodeToString(passwordHash[:]))
		SendPacket(f, "PWD_CHALLENGE", hex.EncodeToString(h.Sum(nil)))
	case <-timer.C:
		c.Fatalf("No PWD_CHALLENGE arrived, though we expected one.")
	}
}

// A login sends TIME before the client is added to the server; let that finish.
func WaitForLoginToFinish() {
	time.Sleep(5 * time.Millisecond)
}

func ExpectLoginAsUnregisteredWorks(c *C, f FakeConn, name string) {
	SendPacket(f, "LOGIN", BUILD21, name, "build-16", false, "nonce-"+name)
	ExpectPacket(c, f, "LOGIN", name, "UNREGISTERED")
	ExpectPacket(c, f, "TIME", Matching("\\d+"))
	WaitForLoginToFinish()
}

func ExpectRegisteredLoginWorks(c *C, f FakeConn, name, buildId, password, permissions string) {
	SendPacket(f, "LOGIN", BUILD21, name, buildId, true, "nonce-"+name)
	AnswerPasswordChallenge(c, f, password)
	ExpectPacket(c, f, "LOGIN", name, permissions)
	ExpectPacket(c, f, "TIME", Matching("\\d+"))
	WaitForLoginToFinish()
}

func ExpectLoginAsOttoWorks(c *C, f FakeConn) {
	ExpectRegisteredLoginWorks(c, f, "otto", "build-17", "ottoiscool", "REGISTERED")
}

func ExpectLoginAsSirVerWorks(c *C, f FakeConn) {
	ExpectRegisteredLoginWorks(c, f, "SirVer", "build-18", "123456", "SUPERUSER")
}

func ExpectServerToShutdownCleanly(c *C, server *Server) {
	WaitForLoginToFinish()
	server.InitiateShutdown()
	server.WaitTillShutdown()
	c.Assert(server.NrActiveClients(), Equals, 0)
}

// FakeGamePingerFactory injects a scripted GamePinger into a server. Kept as
// part of the local test fixture API used by the game tests.
type FakeGamePingerFactory struct {
	pinger GamePinger
}

func (f FakeGamePingerFactory) New(ip string, timeout time.Duration) *GamePinger {
	return &f.pinger
}

// gameTestSetup logs in bert (clients[0], unregistered) and otto (clients[1],
// registered); optionally logs in SirVer (clients[2], superuser). It shortens
// the forget/game-ping timeouts, injects a scripted pinger and drains the
// login/announcement broadcast queues so callers start from a clean packet
// stream.
func gameTestSetup(c *C, loginThirdConnection bool) (*Server, []FakeConn, GamePinger) {
	server, clients := SetupServer(c, 3)
	server.SetClientForgetTimeout(30 * time.Millisecond)

	pinger := GamePinger{
		C: make(chan bool, 100),
	}
	server.InjectGamePingerFactory(FakeGamePingerFactory{pinger})
	server.SetGamePingTimeout(5 * time.Millisecond)

	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsOttoWorks(c, clients[1])
	gcSettle()
	for _, f := range clients {
		gcDrain(f)
	}

	if loginThirdConnection {
		ExpectLoginAsSirVerWorks(c, clients[2])
		gcSettle()
		for _, f := range clients {
			gcDrain(f)
		}
	}

	return server, clients, pinger
}

// gcClientRow is one row of a BUILD21 CLIENTS response.
type gcClientRow struct {
	Name, Build, Game, Perm string
}

func gcQueryClients(c *C, f FakeConn) []gcClientRow {
	gcDrain(f)
	SendPacket(f, "CLIENTS")
	p := gcReadCmd(c, f, "CLIENTS")
	if len(p.RawData) < 2 {
		c.Fatalf("short CLIENTS packet: %v", p.RawData)
	}
	n := 0
	for _, ch := range p.RawData[1] {
		n = n*10 + int(ch-'0')
	}
	if len(p.RawData) != 2+4*n {
		c.Fatalf("CLIENTS packet %v is not a BUILD21 response with %d rows", p.RawData, n)
	}
	rows := make([]gcClientRow, 0, n)
	for k := 0; k < n; k++ {
		b := 2 + 4*k
		rows = append(rows, gcClientRow{p.RawData[b], p.RawData[b+1], p.RawData[b+2], p.RawData[b+3]})
	}
	return rows
}

type gcGameRow struct {
	Name, Build, Status string
}

func gcQueryGames(c *C, f FakeConn) []gcGameRow {
	gcDrain(f)
	SendPacket(f, "GAMES")
	p := gcReadCmd(c, f, "GAMES")
	if len(p.RawData) < 2 {
		c.Fatalf("short GAMES packet: %v", p.RawData)
	}
	n := 0
	for _, ch := range p.RawData[1] {
		n = n*10 + int(ch-'0')
	}
	if len(p.RawData) != 2+3*n {
		c.Fatalf("GAMES packet %v is not a response with %d rows", p.RawData, n)
	}
	rows := make([]gcGameRow, 0, n)
	for k := 0; k < n; k++ {
		b := 2 + 3*k
		rows = append(rows, gcGameRow{p.RawData[b], p.RawData[b+1], p.RawData[b+2]})
	}
	return rows
}

func gcFindClient(rows []gcClientRow, name string) *gcClientRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

func gcFindGame(rows []gcGameRow, name string) *gcGameRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

type EndToEndSuite struct{}

var _ = Suite(&EndToEndSuite{})

// Test Packet decoding {{{
func (s *EndToEndSuite) TestSimplePacket(c *C) {
	conn := NewFakeConn(c)
	WriteDataToConnection(conn, "\x00\x07aaaa\x00")
	ExpectPacket(c, conn, "aaaa")
}

func (s *EndToEndSuite) TestSimplePacket1(c *C) {
	conn := NewFakeConn(c)
	WriteDataToConnection(conn, "\x00\x10aaaa\x00bbb\x00cc\x00d\x00")
	ExpectPacket(c, conn, "aaaa", "bbb", "cc", "d")
}

func (s *EndToEndSuite) TestTwoPacketsInOneRead(c *C) {
	conn := NewFakeConn(c)
	WriteDataToConnection(conn, "\x00\x07aaaa\x00\x00\x07aaaa\x00")
	ExpectPacket(c, conn, "aaaa")
	ExpectPacket(c, conn, "aaaa")
}

func (p *EndToEndSuite) TestFragmentedPackets(c *C) {
	conn := NewFakeConn(c)
	WriteDataToConnection(conn, "\x00\x0aCLI", "ENTS\x00\x00\x0a", "CLIENTS\x00\x00\x08")
	ExpectPacket(c, conn, "CLIENTS")
	ExpectPacket(c, conn, "CLIENTS")
}

// }}}
// Test Login {{{
func (s *EndToEndSuite) TestRegisteredUserIncorrectPassword(c *C) {
	server, clients := SetupServer(c, 2)

	SendPacket(clients[0], "LOGIN", BUILD21, "SirVer", "build-18", true, "nonce")
	AnswerPasswordChallenge(c, clients[0], "23456")
	ExpectPacket(c, clients[0], "ERROR", "PWD_CHALLENGE", "WRONG_PASSWORD")

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestRegisteredUserNotExisting(c *C) {
	server, clients := SetupServer(c, 2)

	SendPacket(clients[0], "LOGIN", BUILD21, "bluba", "build-16", true, "nonce")
	ExpectPacket(c, clients[0], "ERROR", "LOGIN", "WRONG_PASSWORD")

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestInactiveOrDeletedUserCannotLogIn(c *C) {
	server, clients := SetupServer(c, 4)

	// Refused before a challenge is sent, so the correct password does not help.
	SendPacket(clients[0], "LOGIN", BUILD21, "inactive", "build-18", true, "nonce0")
	ExpectPacket(c, clients[0], "ERROR", "LOGIN", "WRONG_PASSWORD")
	SendPacket(clients[1], "LOGIN", BUILD21, "deleted", "build-18", true, "nonce1")
	ExpectPacket(c, clients[1], "ERROR", "LOGIN", "WRONG_PASSWORD")
	SendPacket(clients[2], "CHECK_PWD", BUILD21, "inactive", "build-18")
	ExpectPacket(c, clients[2], "ERROR", "CHECK_PWD", "WRONG_PASSWORD")

	// The name stays reserved for its owner.
	SendPacket(clients[3], "LOGIN", BUILD21, "deleted", "build-18", false, "nonce3")
	ExpectPacket(c, clients[3], "LOGIN", "deleted1", "UNREGISTERED")
	ExpectPacket(c, clients[3], "TIME", Matching("\\d+"))

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestLoginAnonymouslyWorks(c *C) {
	server, clients := SetupServer(c, 1)

	SendPacket(clients[0], "LOGIN", BUILD21, "testuser", "build-16", false, "nonce")

	ExpectPacket(c, clients[0], "LOGIN", "testuser", "UNREGISTERED")
	ExpectPacket(c, clients[0], "TIME", Matching("\\d+"))
	clients[0].Close()

	// The server's read loop must process the close and leave the active set.
	gcEventually(c, func() bool { return server.NrActiveClients() == 0 }, "server processes closed login conn")
	c.Assert(server.NrActiveClients(), Equals, 0)

	ExpectServerToShutdownCleanly(c, server)
	ExpectClosed(c, clients[0])
}

func (s *EndToEndSuite) TestLoginUnknownProtocol(c *C) {
	server, clients := SetupServer(c, 1)

	SendPacket(clients[0], "LOGIN", 10, "testuser", "build-16", false)
	ExpectPacket(c, clients[0], "ERROR", "LOGIN", "UNSUPPORTED_PROTOCOL")

	gcEventually(c, clients[0].GotClosed, "conn closed after bad protocol")
	c.Assert(server.NrActiveClients(), Equals, 0)

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestLoginBuild19Unsupported(c *C) {
	server, clients := SetupServer(c, 2)

	SendPacket(clients[0], "LOGIN", BUILD19, "testuser", "build-19", false)
	ExpectPacket(c, clients[0], "ERROR", "LOGIN", "UNSUPPORTED_PROTOCOL")
	// Build 19 sends the plain text password.
	SendPacket(clients[1], "LOGIN", BUILD19, "SirVer", "build-19", true, "123456")
	ExpectPacket(c, clients[1], "ERROR", "LOGIN", "UNSUPPORTED_PROTOCOL")

	gcEventually(c, clients[0].GotClosed, "conn0 closed")
	gcEventually(c, clients[1].GotClosed, "conn1 closed")
	c.Assert(server.NrActiveClients(), Equals, 0)

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestLoginWithKnownUserName(c *C) {
	server, clients := SetupServer(c, 1)

	SendPacket(clients[0], "LOGIN", BUILD21, "SirVer", "build-18", false, "nonce")
	ExpectPacket(c, clients[0], "LOGIN", "SirVer1", "UNREGISTERED")
	ExpectPacket(c, clients[0], "TIME", Matching("\\d+"))

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestLoginOneWasAlreadyThere(c *C) {
	server, clients := SetupServer(c, 2)

	ExpectLoginAsUnregisteredWorks(c, clients[0], "testuser")

	SendPacket(clients[1], "LOGIN", BUILD21, "testuser", "build-16", false, "other-nonce")
	ExpectPacket(c, clients[1], "LOGIN", "testuser1", "UNREGISTERED")
	ExpectPacket(c, clients[1], "TIME", Matching("\\d+"))

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestRegisteredUserCorrectPassword(c *C) {
	server, clients := SetupServer(c, 2)

	ExpectLoginAsSirVerWorks(c, clients[0])
	ExpectLoginAsOttoWorks(c, clients[1])

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Faulty Communication {{{
func (e *EndToEndSuite) TestUnknownPacket(c *C) {
	server, clients := SetupServer(c, 1)
	SendPacket(clients[0], "BLUMBAQUATSCH")
	ExpectPacket(c, clients[0], "ERROR", "GARBAGE_RECEIVED", "INVALID_CMD")

	gcEventually(c, clients[0].GotClosed, "conn closed after unknown packet")
	ExpectServerToShutdownCleanly(c, server)
}

func (e *EndToEndSuite) TestWrongArgumentsInPacket(c *C) {
	server, clients := SetupServer(c, 1)
	SendPacket(clients[0], "LOGIN", "hi")
	ExpectPacket(c, clients[0], "ERROR", "LOGIN", "Invalid integer: 'hi'")

	gcEventually(c, clients[0].GotClosed, "conn closed after bad arguments")
	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestClientCanTimeout(c *C) {
	server, clients := SetupServer(c, 1)
	server.SetClientSendingTimeout(20 * time.Millisecond)

	ExpectLoginAsUnregisteredWorks(c, clients[0], "testuser")

	// No packet for the sending timeout: the server announces the timeout and
	// closes the connection.
	gcExpectCmdFields(c, clients[0], "DISCONNECT", "CLIENT_TIMEOUT")
	gcEventually(c, clients[0].GotClosed, "timed-out conn closed")
	c.Assert(server.NrActiveClients(), Equals, 0)

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Pinging {{{
func (s *EndToEndSuite) TestRegularPingCycle(c *C) {
	server, clients := SetupServer(c, 1)
	server.SetPingCycleTime(10 * time.Millisecond)

	ExpectLoginAsUnregisteredWorks(c, clients[0], "testuser")
	gcDrain(clients[0])

	// Regular ping cycle: answer the PING.
	gcReadCmd(c, clients[0], "PING")
	SendPacket(clients[0], "PONG")

	// A regular packet counts as activity as well.
	SendPacket(clients[0], "CHAT", "hello there", "")
	gcExpectCmdFields(c, clients[0], "CHAT", "testuser", "hello there", "public")

	// Stop answering: the fast timeout path disconnects the client.
	gcExpectCmdFields(c, clients[0], "DISCONNECT", "CLIENT_TIMEOUT")
	gcEventually(c, clients[0].GotClosed, "unresponsive conn closed")
	c.Assert(server.NrActiveClients(), Equals, 0)

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Chat {{{
func (e *EndToEndSuite) TestChat(c *C) {
	server, clients := SetupServer(c, 2)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsUnregisteredWorks(c, clients[1], "ernie")
	gcSettle()
	gcDrain(clients[0])
	gcDrain(clients[1])

	// Send public messages.
	SendPacket(clients[0], "CHAT", "hello there", "")
	gcExpectCmdFields(c, clients[0], "CHAT", "bert", "hello there", "public")
	gcExpectCmdFields(c, clients[1], "CHAT", "bert", "hello there", "public")
	SendPacket(clients[0], "CHAT", "hello <rt>there</rt>\nhow<rtdoyoudo", "")
	// The metaserver forwards chat verbatim; any markup escaping is the
	// client's responsibility.
	rawMultiline := "hello <rt>there</rt>\nhow<rtdoyoudo"
	gcExpectCmdFields(c, clients[0], "CHAT", "bert", rawMultiline, "public")
	gcExpectCmdFields(c, clients[1], "CHAT", "bert", rawMultiline, "public")

	// Send private messages.
	SendPacket(clients[0], "CHAT", "hello there", "ernie")
	SendPacket(clients[0], "CHAT", "hello <rt>there</rt>\nhow<rtdoyoudo", "ernie")
	gcExpectCmdFields(c, clients[1], "CHAT", "bert", "hello there", "private")
	gcExpectCmdFields(c, clients[1], "CHAT", "bert", rawMultiline, "private")

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Disconnect {{{
func (e *EndToEndSuite) TestDisconnect(c *C) {
	server, clients := SetupServer(c, 2)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsOttoWorks(c, clients[1])
	gcSettle()
	gcDrain(clients[1])

	SendPacket(clients[0], "DISCONNECT", "Gotta fly now!")
	clients[0].Close()

	// The remaining lobby client is notified immediately.
	gcReadCmd(c, clients[1], "CLIENTS_UPDATE")
	gcEventually(c, clients[0].GotClosed, "disconnecting conn closed")
	c.Assert(server.NrActiveClients(), Equals, 1)
	c.Assert(server.HasClient("bert"), IsNil)

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Motd / Announcement {{{
func (s *EndToEndSuite) TestMotd(c *C) {
	server, clients := SetupServer(c, 3)
	ExpectLoginAsSirVerWorks(c, clients[0])
	ExpectLoginAsOttoWorks(c, clients[1])
	ExpectLoginAsUnregisteredWorks(c, clients[2], "bert")
	gcSettle()
	for _, f := range clients {
		gcDrain(f)
	}

	// Check Superuser setting motd.
	SendPacket(clients[0], "MOTD", "Schnulz is cool!")
	gcExpectCmdFields(c, clients[0], "CHAT", "", "Schnulz is cool!", "system")
	gcExpectCmdFields(c, clients[1], "CHAT", "", "Schnulz is cool!", "system")

	// Check normal user setting motd.
	SendPacket(clients[1], "MOTD", "Schnulz is cool!")
	gcExpectCmdFields(c, clients[1], "ERROR", "MOTD", "DEFICIENT_PERMISSION")

	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestAnnouncement(c *C) {
	server, clients := SetupServer(c, 3)
	ExpectLoginAsSirVerWorks(c, clients[0])
	ExpectLoginAsOttoWorks(c, clients[1])
	ExpectLoginAsUnregisteredWorks(c, clients[2], "bert")
	gcSettle()
	for _, f := range clients {
		gcDrain(f)
	}

	// Check Superuser announcing.
	SendPacket(clients[0], "ANNOUNCEMENT", "Schnulz is cool!")
	gcExpectCmdFields(c, clients[1], "CHAT", "", "Schnulz is cool!", "system")
	gcExpectCmdFields(c, clients[2], "CHAT", "", "Schnulz is cool!", "system")

	// Check other users can not announce.
	SendPacket(clients[1], "ANNOUNCEMENT", "Schnulz is cool!")
	SendPacket(clients[2], "ANNOUNCEMENT", "Schnulz is cool!")
	gcExpectCmdFields(c, clients[1], "ERROR", "ANNOUNCEMENT", "DEFICIENT_PERMISSION")
	gcExpectCmdFields(c, clients[2], "ERROR", "ANNOUNCEMENT", "DEFICIENT_PERMISSION")

	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test Relay game lifecycle {{{

// gcGameSetup logs in a host (clients[0]=bert) and a mate (clients[1]=otto),
// opens a BUILD21 relay game and has the mate join. Queues are drained and
// the short announce delay makes CLIENTS queries include everyone.
func gcGameSetup(c *C, name string) (*Server, []FakeConn) {
	server, clients := SetupServer(c, 3)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsOttoWorks(c, clients[1])
	ExpectLoginAsSirVerWorks(c, clients[2])
	gcSettle()
	for _, f := range clients {
		gcDrain(f)
	}

	SendPacket(clients[0], "GAME_OPEN", name)
	openPkt := gcReadCmd(c, clients[0], "GAME_OPEN")
	c.Assert(openPkt.RawData, HasLen, 5)
	c.Assert(openPkt.RawData[1], Matches, "^[0-9a-f]+$") // relay challenge
	c.Assert(openPkt.RawData[2], Equals, "127.0.0.1")
	c.Assert(openPkt.RawData[3], Equals, "true")
	c.Assert(openPkt.RawData[4], Equals, "::1")
	gcReadCmd(c, clients[1], "GAMES_UPDATE")
	gcReadCmd(c, clients[2], "GAMES_UPDATE")
	gcReadCmd(c, clients[0], "CLIENTS_UPDATE")
	gcReadCmd(c, clients[1], "CLIENTS_UPDATE")
	gcReadCmd(c, clients[2], "CLIENTS_UPDATE")

	server.GameConnected(name)
	gcReadCmd(c, clients[1], "GAMES_UPDATE")
	gcReadCmd(c, clients[2], "GAMES_UPDATE")

	SendPacket(clients[1], "GAME_CONNECT", name)
	gcExpectCmdFields(c, clients[1], "GAME_CONNECT", "127.0.0.1", "true", "::1")
	gcReadCmd(c, clients[0], "CLIENTS_UPDATE")
	gcReadCmd(c, clients[1], "CLIENTS_UPDATE")
	gcReadCmd(c, clients[2], "CLIENTS_UPDATE")
	gcDrain(clients[2])
	return server, clients
}

func (s *EndToEndSuite) TestRelayGameOpenAndList(c *C) {
	server, clients := gcGameSetup(c, "gc-open")
	defer ExpectServerToShutdownCleanly(c, server)

	// Query from the host connection: its buildId matches the game's, so the
	// protocol maps CONNECTABLE to the "SETUP" status.
	games := gcQueryGames(c, clients[0])
	row := gcFindGame(games, "gc-open")
	c.Assert(row, NotNil)
	c.Assert(row.Status, Equals, "SETUP") // GameConnected moved it to CONNECTABLE

	clientsList := gcQueryClients(c, clients[2])
	bert := gcFindClient(clientsList, "bert")
	otto := gcFindClient(clientsList, "otto")
	sirver := gcFindClient(clientsList, "SirVer")
	c.Assert(bert, NotNil)
	c.Assert(bert.Game, Equals, "gc-open")
	c.Assert(otto, NotNil)
	c.Assert(otto.Game, Equals, "gc-open")
	c.Assert(sirver, NotNil)
	c.Assert(sirver.Game, Equals, "")
}

func (s *EndToEndSuite) TestRelayGameJoinNonexisting(c *C) {
	server, clients := SetupServer(c, 2)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsOttoWorks(c, clients[1])
	gcSettle()
	gcDrain(clients[1])

	SendPacket(clients[1], "GAME_CONNECT", "no-such-game")
	gcExpectCmdFields(c, clients[1], "ERROR", "GAME_CONNECT", "NO_SUCH_GAME")

	clientsList := gcQueryClients(c, clients[1])
	otto := gcFindClient(clientsList, "otto")
	c.Assert(otto, NotNil)
	c.Assert(otto.Game, Equals, "")
	ExpectServerToShutdownCleanly(c, server)
}

func (s *EndToEndSuite) TestRelayGameCreateTwice(c *C) {
	server, clients := gcGameSetup(c, "gc-dup")
	defer ExpectServerToShutdownCleanly(c, server)

	// A second open with the same name is rejected.
	SendPacket(clients[2], "GAME_OPEN", "gc-dup")
	gcExpectCmdFields(c, clients[2], "ERROR", "GAME_OPEN", "GAME_EXISTS")
}

func (s *EndToEndSuite) TestRelayGameStart(c *C) {
	server, clients := gcGameSetup(c, "gc-start")
	defer ExpectServerToShutdownCleanly(c, server)

	// A non-host cannot start.
	SendPacket(clients[1], "GAME_START")
	gcExpectCmdFields(c, clients[1], "ERROR", "GAME_START", "DEFICIENT_PERMISSION")

	// The host starts the game.
	SendPacket(clients[0], "GAME_START")
	gcExpectCmdFields(c, clients[0], "GAME_START")
	gcReadCmd(c, clients[1], "GAMES_UPDATE")
	gcReadCmd(c, clients[2], "GAMES_UPDATE")

	// Query from the host (matching build) to observe the RUNNING status.
	games := gcQueryGames(c, clients[0])
	row := gcFindGame(games, "gc-start")
	c.Assert(row, NotNil)
	c.Assert(row.Status, Equals, "RUNNING")
}

func (s *EndToEndSuite) TestRelayGameNonHostLeaving(c *C) {
	server, clients := gcGameSetup(c, "gc-mate-leave")
	defer ExpectServerToShutdownCleanly(c, server)

	SendPacket(clients[1], "GAME_DISCONNECT")
	gcReadCmd(c, clients[2], "CLIENTS_UPDATE")

	clientsList := gcQueryClients(c, clients[2])
	otto := gcFindClient(clientsList, "otto")
	bert := gcFindClient(clientsList, "bert")
	c.Assert(otto, NotNil)
	c.Assert(otto.Game, Equals, "")
	c.Assert(bert, NotNil)
	c.Assert(bert.Game, Equals, "gc-mate-leave")
	// The room itself stays open.
	c.Assert(gcFindGame(gcQueryGames(c, clients[2]), "gc-mate-leave"), NotNil)
}

func (s *EndToEndSuite) TestRelayGameHostLeaveClosesRoom(c *C) {
	server, clients := gcGameSetup(c, "gc-host-leave")
	defer ExpectServerToShutdownCleanly(c, server)

	// Host leaves the game: the room converges to the closed terminal state and
	// the remaining mate is detached.
	SendPacket(clients[0], "GAME_DISCONNECT")
	gcReadCmd(c, clients[2], "GAMES_UPDATE")
	gcReadCmd(c, clients[2], "CLIENTS_UPDATE")

	c.Assert(server.NrGames(), Equals, 0)
	games := gcQueryGames(c, clients[2])
	c.Assert(len(games), Equals, 0)
	clientsList := gcQueryClients(c, clients[2])
	for _, name := range []string{"bert", "otto"} {
		row := gcFindClient(clientsList, name)
		c.Assert(row, NotNil)
		c.Assert(row.Game, Equals, "")
	}
	// The host stays in the lobby.
	c.Assert(server.HasClient("bert"), NotNil)
}

func (s *EndToEndSuite) TestRelayGameClosedNotification(c *C) {
	server, clients := gcGameSetup(c, "gc-relay-closed")
	defer ExpectServerToShutdownCleanly(c, server)

	server.GameClosed("gc-relay-closed")
	gcReadCmd(c, clients[2], "GAMES_UPDATE")
	gcReadCmd(c, clients[2], "CLIENTS_UPDATE")

	c.Assert(server.NrGames(), Equals, 0)
	games := gcQueryGames(c, clients[2])
	c.Assert(len(games), Equals, 0)
	clientsList := gcQueryClients(c, clients[2])
	for _, name := range []string{"bert", "otto"} {
		row := gcFindClient(clientsList, name)
		c.Assert(row, NotNil)
		c.Assert(row.Game, Equals, "")
	}
}

func (s *EndToEndSuite) TestRelayGameDuplicateCloseIdempotent(c *C) {
	server, clients := gcGameSetup(c, "gc-dup-close")
	defer ExpectServerToShutdownCleanly(c, server)
	gcDrain(clients[2])

	server.GameClosed("gc-dup-close")
	cmds := gcCollectCommands(c, clients[2], 200*time.Millisecond)
	c.Assert(countGCCmd(cmds, "GAMES_UPDATE"), Equals, 1)
	c.Assert(countGCCmd(cmds, "CLIENTS_UPDATE"), Equals, 1)

	// Repeated notifications and pointer removal must stay silent.
	server.GameClosed("gc-dup-close")
	game := server.HasGame("gc-dup-close")
	c.Assert(game, IsNil)
	server.RemoveGame(nil) // no-op safety: must not panic
	cmds = gcCollectCommands(c, clients[2], 200*time.Millisecond)
	c.Assert(len(cmds), Equals, 0)
}

// gcCollectCommands collects command names arriving during dur.
func gcCollectCommands(c *C, f FakeConn, dur time.Duration) []string {
	var cmds []string
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline)
		select {
		case p := <-f.Packets:
			if len(p.RawData) > 0 {
				cmds = append(cmds, p.RawData[0])
			}
		case <-time.After(remaining):
			return cmds
		}
	}
	return cmds
}

func countGCCmd(cmds []string, want string) int {
	n := 0
	for _, cmd := range cmds {
		if cmd == want {
			n++
		}
	}
	return n
}

// }}}
// Test Legacy RELOGIN {{{

// gcLegacyReloginSetup logs in an old BUILD21 session for bert with a known
// nonce and returns the new connection that will send the legacy RELOGIN.
func gcLegacyReloginSetup(c *C) (*Server, []FakeConn) {
	server, clients := SetupServer(c, 2)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert") // nonce "nonce-bert", build-16, proto BUILD21
	gcSettle()
	gcDrain(clients[0])
	return server, clients
}

func (e *EndToEndSuite) TestLegacyReloginPingAndReply(c *C) {
	server, clients := gcLegacyReloginSetup(c)
	defer ExpectServerToShutdownCleanly(c, server)
	server.SetReplacementProbeInterval(5 * time.Second)

	SendPacket(clients[1], "RELOGIN", BUILD21, "bert", "build-16", false, "nonce-bert")
	gcReadCmd(c, clients[0], "PING")
	gcEventually(c, func() bool {
		old := server.HasClient("bert")
		return old != nil && old.IsReplacementPending()
	}, "legacy pending relation")
	SendPacket(clients[0], "PONG")

	gcExpectCmdFields(c, clients[1], "ERROR", "RELOGIN", "CONNECTION_STILL_ALIVE")
	gcEventually(c, clients[1].GotClosed, "rejected legacy relogin closed")
	c.Assert(clients[0].GotClosed(), Equals, false)
	c.Assert(server.NrActiveClients(), Equals, 1)
}

func (e *EndToEndSuite) TestLegacyReloginPingNoReplyTakesOver(c *C) {
	server, clients := gcLegacyReloginSetup(c)
	defer ExpectServerToShutdownCleanly(c, server)
	server.SetPingCycleTime(5 * time.Millisecond)

	SendPacket(clients[1], "RELOGIN", BUILD21, "bert", "build-16", false, "nonce-bert")
	gcReadCmd(c, clients[0], "PING")

	// The old connection never answers: it is timed out and the legacy relogin
	// succeeds with the RELOGIN acknowledgement.
	gcExpectCmdFields(c, clients[0], "DISCONNECT", "CLIENT_TIMEOUT")
	gcEventually(c, clients[0].GotClosed, "old legacy conn closed")
	gcExpectCmdFields(c, clients[1], "RELOGIN")
	gcReadCmd(c, clients[1], "CLIENTS_UPDATE")
	c.Assert(server.NrActiveClients(), Equals, 1)
	c.Assert(server.HasClient("bert"), NotNil)
}

func (e *EndToEndSuite) TestLegacyReloginNotLoggedIn(c *C) {
	server, clients := SetupServer(c, 1)

	SendPacket(clients[0], "RELOGIN", BUILD21, "bert", "build-16", false, "nonce-bert")
	gcExpectCmdFields(c, clients[0], "ERROR", "RELOGIN", "NOT_LOGGED_IN")
	gcEventually(c, clients[0].GotClosed, "relogin conn closed")

	ExpectServerToShutdownCleanly(c, server)
}

func (e *EndToEndSuite) TestLegacyReloginWrongInformation(c *C) {
	server, clients := SetupServer(c, 4)
	ExpectLoginAsUnregisteredWorks(c, clients[0], "bert")
	ExpectLoginAsSirVerWorks(c, clients[1])
	gcSettle()

	// Wrong protocol version.
	SendPacket(clients[2], "RELOGIN", 1, "bert", "build-16", false)
	gcExpectCmdFields(c, clients[2], "ERROR", "RELOGIN", "WRONG_INFORMATION")
	gcEventually(c, clients[2].GotClosed, "wrong-proto conn closed")

	// Wrong nonce for the matching identity.
	SendPacket(clients[3], "RELOGIN", BUILD21, "bert", "build-16", false, "wrong-nonce")
	gcExpectCmdFields(c, clients[3], "ERROR", "RELOGIN", "WRONG_INFORMATION")
	gcEventually(c, clients[3].GotClosed, "wrong-nonce conn closed")

	c.Assert(server.NrActiveClients(), Equals, 2)
	ExpectServerToShutdownCleanly(c, server)
}

// }}}
// Test IRC Bridge {{{
func (s *EndToEndSuite) TestIRCBridge(c *C) {
	var ircbridge = NewIRCBridge("chat.freenode.net:7000", "IRCTest", "IRCTest", "widelands-test", true)
	channels := NewIRCBridgerChannels()
	ircbridge.Connect(channels)
	channels.messagesToIRC <- Message{
		nick:    "Test",
		message: "Hello",
	}
	ircbridge.Quit()
}

// }}}
