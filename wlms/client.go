package main

import (
	"fmt"
	"log"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
)

type Permissions int

const (
	UNREGISTERED Permissions = iota
	REGISTERED
	SUPERUSER
	IRC
)

func (p Permissions) String() string {
	switch p {
	case UNREGISTERED:
		return "UNREGISTERED"
	case REGISTERED:
		return "REGISTERED"
	case SUPERUSER:
		return "SUPERUSER"
	case IRC:
		return "IRC"

	default:
		log.Fatalf("Unknown Permissions: %d", p)
	}
	// Never here
	return ""
}

type State int

const (
	HANDSHAKE State = iota
	CHECK_PWD
	CONNECTED
	RECENTLY_DISCONNECTED
)

// The protocol versions supported by the metaserver
const (
	BUILD19 int = 0
	BUILD20 int = 5
	BUILD21 int = 6
)

func isSupportedVersion(version int) bool {
	// BUILD19 is no longer supported: it sends the password in plain text.
	switch version {
	case BUILD20, BUILD21:
		return true
	}
	return false
}

type Client struct {
	// The connection (net.Conn most likely) that let us talk to the other site.
	conn ReadWriteCloserWithIp

	// We always read one whole packet and send it over this to the consumer.
	dataStream chan *packet.Packet

	// the current connection state. Accessed from the connection's own loop,
	// broadcast snapshots and replacement coordinators, hence atomic.
	state atomic.Int32

	// time of last message received from user.
	timeLastMessage time.Time

	// the protocol version used for communication.
	protocolVersion int

	// is this a registered user/super user?
	permissions Permissions

	// name displayed in the GUI. This is guaranteed to be unique on the Server.
	userName string

	// the buildId of Widelands executable that this client is using.
	buildId string

	// The nonce to link multiple connections by the same client.
	// When a network client connects with LOGIN he also sends a nonce
	// which is stored in this field. Later on it is used to recognize
	// a (re)connecting client and assign its old identity back to it.
	// For registered clients, the nonce is used as temporary storage
	// for the challenge-response processes.
	nonce string

	// The expected response to the challenge sent to a registered client.
	expectedResponse string

	// The game we are currently in. nil if not in game. Shared with the room
	// closure/replacement paths, hence an atomic pointer.
	game atomic.Pointer[Game]

	// Various state variables needed for fulfilling the protocol.
	startToPingTimer *time.Timer
	timeoutTimer     *time.Timer
	waitingForPong   atomic.Bool
	pendingLogin     atomic.Pointer[Client]

	// modernReplacement marks a HANDSHAKE client that entered the replacement
	// flow through the LOGIN+nonce path (as opposed to the legacy RELOGIN
	// command). It selects the verdict/completion branches for pendingLogin
	// relations.
	modernReplacement atomic.Bool

	// A value != nil indicates that we are currently searching for a free name.
	// This is different than a relogin after a short network problem
	replaceCandidates []*Client

	// Whether the client has been announced in the chat and is returned in
	// client lists.
	wasAnnounced atomic.Bool
}

const ANNOUNCE_DELAY time.Duration = 3

type CmdError interface{}

type CmdPacketError struct {
	What string
}
type CriticalCmdPacketError struct {
	What string
}
type InvalidPacketError struct{}

func (c *Client) State() State {
	return State(c.state.Load())
}
func (c *Client) setState(s State, server *Server) {
	old := State(c.state.Load())
	need_broadcast := false
	switch s {
	case HANDSHAKE, RECENTLY_DISCONNECTED:
		need_broadcast = old == CONNECTED
	case CONNECTED:
		need_broadcast = old == HANDSHAKE || old == RECENTLY_DISCONNECTED
	default:
		log.Fatal("Unkown state in setState")
	}
	c.state.Store(int32(s))
	if need_broadcast && s != RECENTLY_DISCONNECTED && c.replaceCandidates == nil {
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	}
}

func (client *Client) Name() string {
	return client.userName
}

func (client *Client) Nonce() string {
	return client.nonce
}

func (client *Client) Permissions() Permissions {
	return client.permissions
}

func (client *Client) PendingLogin() *Client {
	return client.pendingLogin.Load()
}

func (client *Client) setGame(game *Game, server *Server) {
	if client.game.Load() == game {
		return
	}

	oldGame := client.game.Load()
	// Detach locally first; CloseGame also detaches every other member still
	// pointing at the terminated instance.
	client.game.Store(nil)

	closedOldRoom := false
	if oldGame != nil {
		if oldGame.Host() == client.Name() {
			// The host leaving terminates the room, regardless of whether it is
			// self-hosted or relay-backed. All three termination paths converge
			// on Server.CloseGame, which removes the room, clears the room
			// affiliation of the remaining players and broadcasts the updates.
			closedOldRoom = server.CloseGame(oldGame)
		} else {
			oldGame.RemovePlayer(client.Name(), server)
		}
	}

	if game != nil {
		client.game.Store(game)
		game.AddPlayer(client.Name())
	}

	// CloseGame already emitted GAMES_UPDATE + CLIENTS_UPDATE for the terminated
	// room (including this client's cleared affiliation). For ordinary joins
	// and non-host leaves, emit the single client-list update here.
	if !closedOldRoom {
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	}
}

func (client *Client) Game() *Game {
	return client.game.Load()
}

func (c *Client) TimeLastMessage() time.Time {
	return c.timeLastMessage
}

func (client *Client) Disconnect(server *Server) {
	client.conn.Close()
	client.setState(RECENTLY_DISCONNECTED, server)
}

func (client *Client) Announce(server *Server) {
	time.Sleep(server.AnnounceDelay())
	client.AnnounceNow(server)
}

func (client *Client) AnnounceNow(server *Server) {
	// The AddClient and RemoveClient paths each spawn an Announce goroutine;
	// the CAS makes the join/leave broadcast exactly-once even if both fire.
	if server.HasClientObject(client) {
		if client.wasAnnounced.CompareAndSwap(false, true) {
			// Client was not announced but is now in the list. Send "added".
			server.BroadcastToIrc(client.Name() + " has joined the lobby.")
			server.BroadcastToConnectedClients("CLIENTS_UPDATE")
		}
	} else {
		if client.wasAnnounced.CompareAndSwap(true, false) {
			// Client was announced but is no longer in the list. Send "removed".
			server.BroadcastToIrcFromUser(client.Name()+" has left the lobby", client.Name())
			server.BroadcastToConnectedClients("CLIENTS_UPDATE")
		}
	}
	// All other cases: Nothing to do, it was only a short connect/disconnect
	// or a duplicate announcement.
}

func (client *Client) SendPacket(data ...interface{}) {
	if client.conn != nil {
		_, err := client.conn.Write(packet.New(data...))
		if err != nil {
			log.Printf("Warning: Error while sending data to client %v: %v", client.Name(), err)
		}
	}
}

func DealWithNewConnection(conn ReadWriteCloserWithIp, server *Server) {
	client := newClient(conn)
	go client.readingLoop(server)

	defer func() {
		time.AfterFunc(server.ClientForgetTimeout(), func() {
			if server.HasClient(client.Name()) == client {
				client.setGame(nil, server)
				server.RemoveClient(client)
			}
		})
	}()

	client.startToPingTimer.Reset(server.PingCycleTime())
	client.timeoutTimer.Reset(server.ClientSendingTimeout())
	client.waitingForPong.Store(false)

	for {
		select {
		case pkg, ok := <-client.dataStream:
			if !ok {
				if client.State() != RECENTLY_DISCONNECTED {
					log.Printf("Empty data stream for client %v. Will disconnect", client.Name())
					client.failedPong(server)
				}
				// Else the receive failed due to a Disconnect() which is fine
				return
			}
			client.waitingForPong.Store(false)
			client.startToPingTimer.Reset(server.PingCycleTime())
			client.timeoutTimer.Reset(server.ClientSendingTimeout())

			if pending := client.PendingLogin(); pending != nil {
				log.Printf("Dealing with pending replacement probe for old client %v, newcomer is %v", client.Name(), pending.Name())
				// Any packet from the probed connection proves it is still alive.
				// The resolver delivers the verdict exactly once (atomic swap) and
				// clears the relation so a late packet from the replaced connection
				// can no longer reject or kick the successor.
				server.ResolveReplacementProbe(client)
			}

			cmdName, err := pkg.ReadString()
			if err != nil {
				client.Disconnect(server)
				return
			}

			client.timeLastMessage = time.Now()
			handlerFunc := reflect.ValueOf(client).MethodByName(strings.Join([]string{"Handle_", cmdName}, ""))
			pkgErr := CmdError(InvalidPacketError{})
			if handlerFunc.IsValid() {
				handlerFunc := handlerFunc.Interface().(func(*Server, *packet.Packet) CmdError)
				pkgErr = handlerFunc(server, pkg)
			}
			if pkgErr != nil {
				switch pkgErr := pkgErr.(type) {
				case CmdPacketError:
					log.Printf("Error while handling command %v for client %v: %v", cmdName, client.Name(), pkgErr.What)
					client.SendPacket("ERROR", cmdName, pkgErr.What)
				case CriticalCmdPacketError:
					log.Printf("Critical error while handling command %v for client %v: %v", cmdName, client.Name(), pkgErr.What)
					client.SendPacket("ERROR", cmdName, pkgErr.What)
					client.Disconnect(server)
				case InvalidPacketError:
					log.Printf("Error while handling invalid command %v from client %v", cmdName, client.Name())
					client.SendPacket("ERROR", "GARBAGE_RECEIVED", "INVALID_CMD")
					client.Disconnect(server)
				default:
					log.Fatal("Unknown error type returned by handler function")
				}
			}

		case <-client.timeoutTimer.C:
			log.Printf("Timeout of client %v", client.userName)
			client.SendPacket("DISCONNECT", "CLIENT_TIMEOUT")
			client.Disconnect(server)

		case <-client.startToPingTimer.C:
			if !client.waitingForPong.Load() {
				client.restartPingLoop(server.PingCycleTime())
			} else {
				log.Printf("Client %v failed to PONG. Will disconnect", client.Name())
				client.failedPong(server)
			}
		}
	}
}

func (client *Client) failedPong(server *Server) {
	client.SendPacket("DISCONNECT", "CLIENT_TIMEOUT")
	client.Disconnect(server)
	// Atomically claim the pending relation exactly once.
	pending := client.pendingLogin.Swap(nil)
	if pending != nil {
		if !pending.modernReplacement.Load() && pending.replaceCandidates == nil {
			// Legacy RELOGIN path
			log.Printf("Client %v has successfully relogged in", client.Name())
			pending.successfulRelogin(server, client)
		} else {
			log.Printf("Client %v replaced old client with that name", client.Name())
			server.CompleteModernReplacement(client, pending)
		}
	}
}

func newClient(r ReadWriteCloserWithIp) *Client {
	client := &Client{
		conn:              r,
		dataStream:        make(chan *packet.Packet, 10),
		permissions:       UNREGISTERED,
		startToPingTimer:  time.NewTimer(time.Hour * 1),
		timeoutTimer:      time.NewTimer(time.Hour * 1),
		replaceCandidates: nil,
	}
	// state zero value is HANDSHAKE and wasAnnounced zero is false.
	return client
}

func NewIRCClient(nick string) *Client {
	client := &Client{
		permissions: IRC,
		userName:    nick,
		buildId:     "IRC",
		nonce:       "irc",
	}
	client.state.Store(int32(CONNECTED))
	client.wasAnnounced.Store(true)
	return client
}

func (client *Client) readingLoop(server *Server) {
	defer close(client.dataStream)
	for {
		pkg, err := packet.Read(client.conn)
		if err != nil {
			return
		}
		client.dataStream <- pkg
	}
}

func (client *Client) restartPingLoop(pingCycleTime time.Duration) {
	if client.State() == CONNECTED {
		client.SendPacket("PING")
		client.waitingForPong.Store(true)
	}
	client.startToPingTimer.Reset(pingCycleTime)
}

func (client *Client) remoteIp() string {
	host, _, err := net.SplitHostPort(client.conn.RemoteAddr().String())
	if err != nil {
		log.Fatalf("Client %v has no valid ip address", client.userName)
	}
	return host
}

func (newClient *Client) successfulRelogin(server *Server, oldClient *Client) {
	// legacy function
	server.RemoveClient(oldClient)

	newClient.SendPacket("RELOGIN")
	server.AddClient(newClient)
	newClient.setState(CONNECTED, server)
}

func (client *Client) Handle_CHAT(server *Server, pkg *packet.Packet) CmdError {
	var message, receiver string
	if err := pkg.Unpack(&message, &receiver); err != nil {
		return CmdPacketError{err.Error()}
	}

	if len(receiver) == 0 {
		if !client.wasAnnounced.Load() {
			client.AnnounceNow(server)
		}
		server.BroadcastToConnectedClients("CHAT", client.Name(), message, "public")
		server.BroadcastToIrc(client.Name() + ": " + message)
	} else {
		recv_client := server.HasClient(receiver)
		recv_client_irc := server.HasIRCClient(receiver)
		if recv_client == nil {
			if recv_client_irc != nil && recv_client_irc.permissions == IRC {
				// Bad luck, whispering to IRC is not supported yet
				client.SendPacket("CHAT", "", "Private messages to IRC users are not supported.", "system")
			} else if client.protocolVersion >= BUILD20 {
				client.SendPacket("ERROR", "CHAT", "NO_SUCH_USER")
			}
			return nil
		} else {
			if recv_client != client {
				// Don't send the message if sender and receiver are the same
				// A "copy" of this message is generated at the sender anyway
				recv_client.SendPacket("CHAT", client.Name(), message, "private")
			}
		}
	}
	return nil
}

func (client *Client) Handle_CMD(server *Server, pkg *packet.Packet) CmdError {
	var cmd, params string
	if err := pkg.Unpack(&cmd, &params); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}

	switch cmd {
	case "kick":
		recv_client := server.HasClient(params)
		if recv_client != nil && recv_client.permissions != SUPERUSER {
			server.AddKickedClient(recv_client)
			recv_client.Disconnect(server)
			server.RemoveClient(recv_client)
			server.BroadcastToConnectedClients("CLIENTS_UPDATE")
			client.SendPacket("CHAT", "", "Kicked the user for 5 minutes.", "system")
			return nil
		}
		game := server.HasGame(params)
		if game != nil {
			if game.UsesRelay() {
				server.RelayRemoveGame(params)
			}
			server.RemoveGame(game)
			return nil
		}
		if recv_client != nil && recv_client.permissions == SUPERUSER {
			client.SendPacket("CHAT", "", "Kicking admin users is not supported.", "system")
			return nil
		}
		recv_client_irc := server.HasIRCClient(params)
		if recv_client_irc != nil && recv_client_irc.permissions == IRC {
			client.SendPacket("CHAT", "", "Kicking IRC users is not supported.", "system")
			return nil
		}
		if client.protocolVersion >= BUILD20 {
			client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			return nil
		}
	case "ban":
		recv_client := server.HasClient(params)
		if recv_client != nil {
			if recv_client.permissions == SUPERUSER {
				client.SendPacket("CHAT", "", "Banning admin users is not supported.", "system")
				return nil
			}
			server.AddBannedClient(recv_client)
			recv_client.Disconnect(server)
			server.RemoveClient(recv_client)
			server.BroadcastToConnectedClients("CLIENTS_UPDATE")
			client.SendPacket("CHAT", "", "Banning the IP of the user for 24 hours.", "system")
			return nil
		}
		recv_client_irc := server.HasIRCClient(params)
		if recv_client_irc != nil && recv_client_irc.permissions == IRC {
			client.SendPacket("CHAT", "", "Banning IRC users is not supported.", "system")
			return nil
		}
		if client.protocolVersion >= BUILD20 {
			client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			return nil
		}
	case "warn":
		parts := strings.SplitN(params, " ", 2)
		if len(parts) != 2 {
			return CmdPacketError{"INVALID_CMD_PARAMETERS"}
		}
		recv_client := server.HasClient(parts[0])
		recv_client_irc := server.HasIRCClient(parts[0])
		if recv_client == nil {
			if recv_client_irc != nil && recv_client_irc.permissions == IRC {
				// Bad luck, whispering to IRC is not supported yet
				client.SendPacket("CHAT", "", "Private messages to IRC users are not supported.", "system")
			} else if client.protocolVersion >= BUILD20 {
				client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			}
			return nil
		} else {
			recv_client.SendPacket("CHAT", "", parts[1], "system")
		}

	default:
		return CmdPacketError{"UNKNOWN_COMMAND"}
	}

	return nil
}

func (client *Client) Handle_MOTD(server *Server, pkg *packet.Packet) CmdError {
	var message string
	if err := pkg.Unpack(&message); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}
	server.SetMotd(message)
	server.BroadcastToConnectedClients("CHAT", "", server.Motd(), "system")
	return nil
}

func (client *Client) Handle_ANNOUNCEMENT(server *Server, pkg *packet.Packet) CmdError {
	var message string
	if err := pkg.Unpack(&message); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}
	server.BroadcastToConnectedClients("CHAT", "", message, "system")
	return nil
}

func (client *Client) Handle_DISCONNECT(server *Server, pkg *packet.Packet) CmdError {
	var reason string
	if err := pkg.Unpack(&reason); err != nil {
		log.Printf("Client %v left for unknown reason", client.Name())
		return CmdPacketError{err.Error()}
	}
	log.Printf("Client %v left. Reason: '%v'", client.Name(), reason)

	client.setGame(nil, server)

	client.Disconnect(server)
	server.RemoveClient(client)
	// The client is gone from the active list now; tell the lobby immediately
	// instead of waiting for the delayed announcement goroutine.
	server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	return nil
}

func (client *Client) Handle_PONG(server *Server, pkg *packet.Packet) CmdError {
	// Nothing to do, is handled in the main receive loop
	return nil
}

func (c *Client) Handle_LOGIN(server *Server, pkg *packet.Packet) CmdError {
	if c.State() == CONNECTED {
		// Client is already connected? Then LOGIN isn't permitted
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	var isRegisteredOnServer bool
	if err := pkg.Unpack(&c.protocolVersion, &c.userName, &c.buildId, &isRegisteredOnServer); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	log.Printf("Client %v wants to log in (%v, version %v, registered=%v)", c.userName, c.buildId, c.protocolVersion, isRegisteredOnServer)

	// Check protocol version
	if !isSupportedVersion(c.protocolVersion) {
		return CriticalCmdPacketError{"UNSUPPORTED_PROTOCOL"}
	}

	nonce, err := pkg.ReadString()
	if err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	c.nonce = nonce

	// Check if the user has been banned
	if server.IsBannedClient(c) {
		if c.protocolVersion < BUILD21 {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		} else {
			return CriticalCmdPacketError{"BANNED"}
		}
	}

	// Check if registered. If it is, check credentials. If invalid, abort.
	if isRegisteredOnServer {
		if !server.UserDb().ContainsName(c.userName) {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		}
		// Send a challenge for secure passwort transmission
		return c.sendChallenge(server)
	}
	return c.findReplaceCandidates(server, isRegisteredOnServer)
}

func (c *Client) Handle_CHECK_PWD(server *Server, pkg *packet.Packet) CmdError {
	if c.State() == CONNECTED {
		// Client is already connected? Then LOGIN isn't permitted
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	if err := pkg.Unpack(&c.protocolVersion, &c.userName, &c.buildId); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	log.Printf("Client %v wants to check its password (%v, version %v)", c.userName, c.buildId, c.protocolVersion)

	// Check protocol version
	if c.protocolVersion < BUILD21 {
		return CriticalCmdPacketError{"UNSUPPORTED_PROTOCOL"}
	}

	// Check if registered. If it is, check credentials. If invalid, abort.
	if !server.UserDb().ContainsName(c.userName) {
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	// Send a challenge for secure passwort transmission
	if err := c.sendChallenge(server); err != nil {
		return err
	}
	c.state.Store(int32(CHECK_PWD))
	return nil
}

func (c *Client) sendChallenge(server *Server) CmdError {
	// The nonce is empty when using challenge-response. Use it to store the response
	var challenge string
	var success bool
	challenge, c.expectedResponse, success = server.UserDb().GenerateChallengeResponsePairFromUsername(c.userName)
	if !success {
		// No password set, or the website account is inactive or deleted
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	c.SendPacket("PWD_CHALLENGE", challenge)
	return nil
}

func (c *Client) Handle_PWD_CHALLENGE(server *Server, pkg *packet.Packet) CmdError {
	var response string
	if err := pkg.Unpack(&response); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	if c.expectedResponse != response {
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	// Password is fine
	switch c.State() {
	case HANDSHAKE:
		c.permissions = server.UserDb().Permissions(c.userName)
		c.nonce = server.UserDb().GenerateDowngradedUserNonce(c.userName, c.userName)
		return c.findReplaceCandidates(server, true)
	case CHECK_PWD:
		c.state.Store(int32(HANDSHAKE))
		permissions := server.UserDb().Permissions(c.userName)
		c.SendPacket("PWD_OK", c.userName, permissions.String())
	default:
		c.SendPacket("ERROR", "PWD_CHALLENGE", "Invalid connection state")
		c.Disconnect(server)
	}
	return nil
}

func (c *Client) findReplaceCandidates(server *Server, isRegisteredOnServer bool) CmdError {
	// Check for clients which are using the same nonce
	c.replaceCandidates = server.FindClientsToReplace(c.nonce, c.userName)
	if len(c.replaceCandidates) == 0 {
		// Noone connected with our nonce
		c.replaceCandidates = nil
		// TODO(Notabilis): Maybe do the ContainsName() check here case-insensitive?
		//                  Having "Peter" and "peter" is quite strange. Same for HasClient().
		if server.HasClient(c.userName) == nil && (isRegisteredOnServer || !server.UserDb().ContainsName(c.userName)) {
			// Name not in use
			return c.loginDone(server)
		} else if (server.HasClient(c.userName) == server.HasIRCClient(c.userName)) && isRegisteredOnServer {
			// Name is used on IRC but belongs to a registered user on the metaserver
			return c.loginDone(server)
		}
		// Name is in use or registered for someone else: Search for a free one
		c.findUnconnectedName(server)
		return nil
	}
	// A nonce-matching connection exists: this is a modern LOGIN-based
	// replacement attempt (as opposed to the legacy RELOGIN command).
	c.modernReplacement.Store(true)
	c.checkCandidates(server)
	return nil
}

func (c *Client) loginDone(server *Server) CmdError {
	if c.State() != HANDSHAKE {
		log.Printf("Told to finish login of client %v but client already is logged in. Disconnecting.", c.Name())
		c.SendPacket("ERROR", "LOGIN", "ALREADY_LOGGED_IN")
		c.Disconnect(server)
		return nil
	}

	log.Printf("Client %v logged in (%v, version %v, %v)", c.userName, c.buildId, c.protocolVersion, c.permissions)

	// The candidate search is finished (or this login is a direct one). Clear
	// the marker before transitioning to CONNECTED so the state-change broadcast
	// is emitted for the final identity exactly once.
	c.replaceCandidates = nil
	c.modernReplacement.Store(false)

	c.SendPacket("LOGIN", c.userName, c.permissions.String())
	if c.protocolVersion <= BUILD19 {
		// Old MotD, now only used in build 19 and older. Newer client display this text locally
		c.SendPacket("CHAT", "", "Welcome on the Widelands Metaserver!", "system")

	}
	c.SendPacket("TIME", int(time.Now().Unix()))
	if c.protocolVersion <= BUILD19 {
		c.SendPacket("CHAT", "", "Our forums can be found at:", "system")
		c.SendPacket("CHAT", "", "https://www.widelands.org/forum/", "system")
		c.SendPacket("CHAT", "", "For reporting bugs, visit:", "system")
		c.SendPacket("CHAT", "", "https://www.widelands.org/wiki/ReportingBugs/", "system")
	}
	server.AddClient(c)
	c.setState(CONNECTED, server)

	if len(server.Motd()) != 0 {
		c.SendPacket("CHAT", "", server.Motd(), "system")
	}
	return nil

}

func (c *Client) checkCandidates(server *Server) {
	if c.State() != HANDSHAKE {
		log.Printf("Told to check candidates for client %v but client already is logged in. Disconnecting.", c.Name())
		c.SendPacket("ERROR", "LOGIN", "ALREADY_LOGGED_IN")
		c.Disconnect(server)
		return
	}
	log.Printf("Client %v checks for client to replace, %v found", c.userName, len(c.replaceCandidates))
	if len(c.replaceCandidates) == 0 {
		c.findUnconnectedName(server)
		return
	}
	var oldClient *Client
	oldClient, c.replaceCandidates = c.replaceCandidates[0], c.replaceCandidates[1:]
	// Keep the remaining slice non-nil so the legacy-vs-modern discrimination
	// (replaceCandidates == nil) stays reliable.
	if len(c.replaceCandidates) == 0 {
		c.replaceCandidates = []*Client{}
	}
	if oldClient.userName != c.userName && c.permissions != UNREGISTERED {
		// TODO(Notabilis): This can probably done later when the oldClient really is replaced
		// Other username: Drop permissions
		c.nonce = server.UserDb().GenerateDowngradedUserNonce(c.userName, oldClient.userName)
		c.permissions = UNREGISTERED
	}
	if oldClient.PendingLogin() != nil {
		// If there is a login pending, skip the old client
		c.checkCandidates(server)
		return
	}
	if oldClient.State() == RECENTLY_DISCONNECTED {
		// Already known as offline: take over its identity and room directly.
		// Validate the inherited room against the live list; AddClient repeats
		// the check under the server lock to close the close/takeover race.
		c.userName = oldClient.userName
		oldGame := oldClient.Game()
		if oldGame != nil && !oldGame.IsClosed() && server.HasGame(oldGame.Name()) == oldGame {
			c.game.Store(oldGame)
			oldGame.AddPlayer(c.userName)
		}
		// Detach the tombstone from the room so its late cleanup can never
		// terminate the room the successor now owns.
		oldClient.game.Store(nil)
		oldClient.pendingLogin.Store(nil)
		server.RemoveClient(oldClient)
		c.loginDone(server)
	} else {
		// Start a fast ping and check whether the client is still active
		oldClient.restartPingLoop(server.ReplacementProbeInterval())
		oldClient.pendingLogin.Store(c)
	}
}

func (c *Client) findUnconnectedName(server *Server) {
	log.Printf("Client %v generates new name", c.userName)
	nameIndex := 0
	baseName := c.userName
	loops := 0
	for {
		loops++
		if loops > 1000 {
			// This code should never be reached but there is an unreproduced bug where this loop
			// looped forever. See https://github.com/widelands/widelands-metaserver/issues/38
			log.Printf("ERROR: Tried to find an unused name for client %v but failed 1000 times. This should not happen", baseName)
			c.Disconnect(server)
			return
		}
		// Generate new name
		nameIndex++
		c.userName = fmt.Sprintf("%s%d", baseName, nameIndex)

		if server.UserDb().ContainsName(c.userName) {
			continue
		}

		oldClient := server.HasClient(c.userName)
		if oldClient == nil {
			// Found a free name
			if c.protocolVersion >= BUILD20 && (c.permissions == REGISTERED || c.permissions == SUPERUSER) {
				c.nonce = server.UserDb().GenerateDowngradedUserNonce(baseName, c.userName)
			}
			c.permissions = UNREGISTERED
			c.loginDone(server)
			return
		}
	}
}

// Only for legacy clients
func (client *Client) Handle_RELOGIN(server *Server, pkg *packet.Packet) CmdError {
	if client.State() != HANDSHAKE {
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	var isRegisteredOnServer bool
	var protocolVersion int
	var userName, buildId, nonce string
	if err := pkg.Unpack(&protocolVersion, &userName, &buildId, &isRegisteredOnServer); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}

	if isRegisteredOnServer || protocolVersion >= BUILD20 {
		n, err := pkg.ReadString()
		if err != nil {
			return CriticalCmdPacketError{err.Error()}
		}
		nonce = n
	}

	// Check if the user has been banned
	if server.IsBannedClient(client) {
		if client.protocolVersion < BUILD21 {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		} else {
			return CriticalCmdPacketError{"BANNED"}
		}
	}

	oldClient := server.HasClient(userName)
	if oldClient == nil {
		return CriticalCmdPacketError{"NOT_LOGGED_IN"}
	}

	informationMatches :=
		protocolVersion == oldClient.protocolVersion &&
			buildId == oldClient.buildId &&
			nonce == oldClient.nonce

	// Don't check permissions since they might have been different from what the client requested.
	// The current client understands the "permission downgrade" but I can't modify the old one.

	if !informationMatches {
		return CriticalCmdPacketError{"WRONG_INFORMATION"}
	}

	client.timeLastMessage = time.Now()
	client.protocolVersion = oldClient.protocolVersion
	client.permissions = oldClient.permissions
	client.userName = oldClient.userName
	client.buildId = oldClient.buildId
	client.game.Store(oldClient.Game())
	client.nonce = oldClient.nonce

	log.Printf("Client %v wants to reconnect.\n", client.Name())
	if oldClient.State() == RECENTLY_DISCONNECTED {
		log.Printf(" Successfully immediately, because we had a recent disconnect")
		client.successfulRelogin(server, oldClient)
	} else {
		log.Printf(" Send to handshaking first")
		client.state.Store(int32(HANDSHAKE))
		// Force a quicker ping now, so that handshaking goes smoothly.
		oldClient.restartPingLoop(server.ReplacementProbeInterval() * 3 / 2)
		oldClient.pendingLogin.Store(client)
	}
	return nil
}

func (client *Client) Handle_GAME_OPEN(server *Server, pkg *packet.Packet) CmdError {
	var gameName string
	if client.protocolVersion == BUILD19 {
		var maxPlayer int
		if err := pkg.Unpack(&gameName, &maxPlayer); err != nil {
			return CmdPacketError{err.Error()}
		}
	} else {
		if err := pkg.Unpack(&gameName); err != nil {
			return CmdPacketError{err.Error()}
		}
	}
	if server.HasGame(gameName) != nil {
		return CmdPacketError{"GAME_EXISTS"}
	}

	if client.protocolVersion == BUILD19 {
		// Client does not support the relay server. Let him host his game
		log.Printf("Starting new game '%v' on computer of host %v", gameName, client.Name())
		client.setGame(NewGame(client.userName, client.buildId, server, gameName, false /* do not use relay */), server)
	} else {
		// Client does support the relay server. Start a game there
		log.Printf("Starting new game '%v' on relay for host %v", gameName, client.Name())
		var challenge, response string
		var success bool
		if client.permissions == REGISTERED || client.permissions == SUPERUSER {
			challenge, response, success = server.UserDb().GenerateChallengeResponsePairFromUsername(client.userName)
		} else {
			challenge, response, success = GenerateChallengeResponsePairFromSecret(client.nonce)
		}
		if !success {
			// Should not happen
			log.Printf("Error: Failed to generate challenge/response for client %v when opening game on relay", client.userName)
			client.Disconnect(server)
			return nil
		}
		created := server.RelayCreateGame(gameName, response)
		if !created {
			// Not good. Should not happen
			return CmdPacketError{"RELAY_ERROR"}
		}
		game := NewGame(client.userName, client.buildId, server, gameName, true /* use relay */)
		ips := server.GetRelayAddresses()
		// Send that IP address version first the client is using
		if client.conn.RemoteAddr().(*net.TCPAddr).IP.To4() != nil {
			client.SendPacket("GAME_OPEN", challenge, ips.ipv4, true, ips.ipv6)
		} else {
			client.SendPacket("GAME_OPEN", challenge, ips.ipv6, true, ips.ipv4)
		}
		client.setGame(game, server)
	}

	log.Printf("Client %v hosts game '%v'", client.userName, gameName)
	return nil
}

func (client *Client) Handle_GAME_CONNECT(server *Server, pkg *packet.Packet) CmdError {
	gameName, err := pkg.ReadString()
	if err != nil {
		return CmdPacketError{err.Error()}
	}

	game := server.HasGame(gameName)
	if game == nil {
		return CmdPacketError{"NO_SUCH_GAME"}
	}

	log.Printf("Client %v joined game '%v'", client.userName, game.Name())
	if client.protocolVersion == BUILD19 {
		if game.UsesRelay() {
			// Should never happen. The game should be a legacy game,
			// since the client only sees those as open
			return CmdPacketError{"NO_SUCH_GAME"}
		}
		// Legacy client: Send the IPv4 address, which is the only one the client has
		host := server.HasClient(game.Host())
		client.SendPacket("GAME_CONNECT", host.remoteIp())
	} else {
		// Newer client which possibly supports two IPs and uses the relay
		ips := server.GetRelayAddresses()
		// Send that IP address version first the client is using
		if client.conn.RemoteAddr().(*net.TCPAddr).IP.To4() != nil {
			client.SendPacket("GAME_CONNECT", ips.ipv4, true, ips.ipv6)
		} else {
			client.SendPacket("GAME_CONNECT", ips.ipv6, true, ips.ipv4)
		}
	}
	client.setGame(game, server)
	return nil
}

func (client *Client) Handle_GAME_START(server *Server, pkg *packet.Packet) CmdError {
	game := client.Game()
	if game == nil {
		return InvalidPacketError{}
	}

	if game.Host() != client.Name() {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}

	client.SendPacket("GAME_START")
	game.SetState(server, RUNNING)
	return nil
}

func (client *Client) Handle_GAME_DISCONNECT(server *Server, pkg *packet.Packet) CmdError {
	client.setGame(nil, server)
	return nil
}

func (client *Client) Handle_CLIENTS(server *Server, pkg *packet.Packet) CmdError {
	var nrClients int = 0
	nFields := 4
	if client.protocolVersion < BUILD20 {
		nFields = 5
	}
	server.ForeachActiveClient(func(otherClient *Client) {
		// Hide IRC users in the lobby of build19 clients. They would appear
		// at the top of the player list, confusing the user
		if client.protocolVersion == BUILD19 && otherClient.permissions == IRC {
			return
		}
		// Only list clients that have been announced
		if !otherClient.wasAnnounced.Load() && otherClient != client {
			return
		}
		nrClients++
	})
	data := make([]interface{}, 2+nrClients*nFields)

	data[0] = "CLIENTS"
	data[1] = nrClients
	n := 2
	server.ForeachActiveClient(func(otherClient *Client) {
		if client.protocolVersion == BUILD19 && otherClient.permissions == IRC {
			return
		}
		if !otherClient.wasAnnounced.Load() && otherClient != client {
			return
		}
		data[n+0] = otherClient.userName
		data[n+1] = otherClient.buildId
		if g := otherClient.Game(); g != nil {
			data[n+2] = g.Name()
		} else {
			data[n+2] = ""
		}
		data[n+3] = otherClient.permissions.String()
		if client.protocolVersion < 4 {
			data[n+4] = ""
		}
		n += nFields
	})
	client.SendPacket(data...)
	return nil
}

func (client *Client) Handle_GAMES(server *Server, pkg *packet.Packet) CmdError {
	nrGames := server.NrGames()
	data := make([]interface{}, 2+nrGames*3)

	isReleaseBuild := func(b string) bool {
		return strings.HasPrefix(b, "build-")
	}
	releaseClient := isReleaseBuild(client.buildId)
	versionsMatch := func(game *Game) bool {
		// Its the same version? Of course that works
		if game.BuildId() == client.buildId {
			return true
		}
		// It might work if both are development clients
		return !releaseClient && !isReleaseBuild(game.BuildId())
	}

	data[0] = "GAMES"
	data[1] = nrGames
	n := 2
	server.ForeachGame(func(game *Game) {
		data[n+0] = game.Name()
		data[n+1] = game.BuildId()
		if client.protocolVersion == BUILD19 {
			data[n+2] = !game.UsesRelay() && game.State() == CONNECTABLE && game.BuildId() == client.buildId
		} else {
			if !game.UsesRelay() || !versionsMatch(game) {
				data[n+2] = "CLOSED"
			} else if game.State() == CONNECTABLE {
				data[n+2] = "SETUP"
			} else if game.State() == RUNNING {
				data[n+2] = "RUNNING"
			} else {
				// For half a second before the host of the game connects to the relay
				data[n+2] = "CLOSED"
			}
		}
		n += 3
	})
	client.SendPacket(data...)
	return nil
}
