package main

import (
	"container/list"
	"github.com/widelands/widelands-metaserver/wlnr/relayinterface"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const NETCMD_METASERVER_PING = "\x00\x03@"

type ReadWriteCloserWithIp interface {
	io.ReadWriteCloser
	RemoteAddr() net.Addr
}

type BannedIP struct {
	ip    string
	until time.Time
}

type Server struct {
	acceptedConnections  chan ReadWriteCloserWithIp
	shutdownServer       chan bool
	serverHasShutdown    chan bool
	clients              *list.List
	games                *list.List
	user_db              UserDb
	motd                 string
	clientSendingTimeout time.Duration
	pingCycleTime        time.Duration

	// Time in which a game has to respond to the first ping.
	gameInitialPingTimeout time.Duration

	// Time a game has to respond to all consecutive pings.
	gamePingTimeout time.Duration

	clientForgetTimeout time.Duration

	// A room whose last activity is older than this is reaped by the idle
	// sweep. The production default mirrors the old 7-day safety net; tests
	// shorten it or call SweepIdleGames directly.
	gameIdleTimeout time.Duration

	// Probe interval used when a freshly logged-in connection asks to replace
	// an existing, still connected one. Zero means PingCycleTime()/5.
	replacementProbeTimeout time.Duration

	// Delay before a newly added client is announced to the lobby/IRC. The
	// production default is ANNOUNCE_DELAY (3s); tests shorten it so CLIENTS
	// queries observe the announced roster without sleeping seconds.
	announceDelay time.Duration

	gamePingerFactory GamePingerFactory
	irc               *IRCBridgerChannels
	relay             relayinterface.Client
	// The IP addresses of the wlnr instance
	relay_address AddressPair

	// A list of IPs that has been banned for some time
	banned *list.List

	// mu guards the clients and games lists and the identity/room transition
	// decisions that span several connections (replacement verdict, room
	// closure and membership handover). Packet sends and other blocking calls
	// must not happen while holding mu.
	mu sync.Mutex

	// nextGameID assigns stable instance ids to Game values. It is only touched
	// while holding mu.
	nextGameID uint64
}

type GamePingerFactory interface {
	New(ip string, timeout time.Duration) *GamePinger
}

// The timing/configuration values are mutated by tests (and, for MotD, by
// admin commands) while connection loops read them, so all access goes through
// mu. The lock is never held across packet writes or other blocking calls.
func (s *Server) ClientSendingTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.clientSendingTimeout
}

func (s *Server) SetClientSendingTimeout(d time.Duration) {
	s.mu.Lock()
	s.clientSendingTimeout = d
	s.mu.Unlock()
}

func (s *Server) PingCycleTime() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pingCycleTime
}
func (s *Server) SetPingCycleTime(d time.Duration) {
	s.mu.Lock()
	s.pingCycleTime = d
	s.mu.Unlock()
}

func (s *Server) GamePingTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gamePingTimeout
}
func (s *Server) SetGamePingTimeout(v time.Duration) {
	s.mu.Lock()
	s.gamePingTimeout = v
	s.mu.Unlock()
}

func (s *Server) GameInitialPingTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gameInitialPingTimeout
}
func (s *Server) SetGameInitialPingTimeout(v time.Duration) {
	s.mu.Lock()
	s.gameInitialPingTimeout = v
	s.mu.Unlock()
}

func (s *Server) ClientForgetTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.clientForgetTimeout
}
func (s *Server) SetClientForgetTimeout(v time.Duration) {
	s.mu.Lock()
	s.clientForgetTimeout = v
	s.mu.Unlock()
}

func (s *Server) GameIdleTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gameIdleTimeout > 0 {
		return s.gameIdleTimeout
	}
	return 7 * 24 * time.Hour
}
func (s *Server) SetGameIdleTimeout(v time.Duration) {
	s.mu.Lock()
	s.gameIdleTimeout = v
	s.mu.Unlock()
}

// ReplacementProbeInterval is the short fast-ping window in which an existing
// connection is asked to prove it is still alive before its identity is taken
// over.
func (s *Server) ReplacementProbeInterval() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.replacementProbeTimeout > 0 {
		return s.replacementProbeTimeout
	}
	return s.pingCycleTime / 5
}
func (s *Server) SetReplacementProbeInterval(v time.Duration) {
	s.mu.Lock()
	s.replacementProbeTimeout = v
	s.mu.Unlock()
}

func (s *Server) AnnounceDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.announceDelay > 0 {
		return s.announceDelay
	}
	return ANNOUNCE_DELAY * time.Second
}
func (s *Server) SetAnnounceDelay(v time.Duration) {
	s.mu.Lock()
	s.announceDelay = v
	s.mu.Unlock()
}

func (s *Server) Motd() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.motd
}
func (s *Server) SetMotd(v string) {
	s.mu.Lock()
	s.motd = v
	s.mu.Unlock()
}

func (s *Server) UserDb() UserDb {
	return s.user_db
}

func (s *Server) InitiateShutdown() error {
	s.shutdownServer <- true
	return nil
}

func (s *Server) WaitTillShutdown() {
	<-s.serverHasShutdown
}

func (s *Server) NewGamePinger(ip string, ping_timeout time.Duration) *GamePinger {
	return s.gamePingerFactory.New(ip, ping_timeout)
}

func (s *Server) AddClient(client *Client) {
	s.mu.Lock()
	// A client may carry a room membership inherited from a replaced
	// connection. If that room was closed while the takeover was in flight,
	// never re-attach the dead instance.
	if g := client.Game(); g != nil && !s.gameRegisteredLocked(g) {
		client.game.Store(nil)
	}
	s.clients.PushBack(client)
	s.mu.Unlock()
	if client.Permissions() != IRC {
		go client.Announce(s)
	}
}

// RemoveClient removes exactly the given connection object from the client
// list. Removal is pointer based, so a replaced old connection can never remove
// the new connection that took its identity. It reports whether the client was
// present.
func (s *Server) RemoveClient(client *Client) bool {
	// Sanity check: make sure this user is not in our list of clients more than
	// once.
	cntGame := 0
	cntIRC := 0
	s.mu.Lock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		if e.Value.(*Client).Name() == client.Name() {
			if e.Value.(*Client).Permissions() == IRC {
				cntIRC++
			} else {
				cntGame++
			}
		}
	}

	removed := false
	// Now remove the client for good if it is around.
	for e := s.clients.Front(); e != nil; e = e.Next() {
		if e.Value.(*Client) == client {
			s.clients.Remove(e)
			removed = true
			break
		}
	}
	s.mu.Unlock()

	if cntIRC > 1 {
		log.Printf("Warning: IRC client %s is in the client list %d times", client.Name(), cntIRC)
	}
	if cntGame > 1 {
		log.Printf("Warning: Game client %s is in the client list %d times", client.Name(), cntGame)
	}

	if removed && client.Permissions() != IRC {
		log.Printf("Removing client %s", client.Name())
		go client.Announce(s)
	}
	return removed
}

func (s *Server) HasClient(name string) *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client.Name() == name && client.Permissions() != IRC {
			return client
		}
	}
	return nil
}

func (s *Server) HasClientObject(c *Client) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client == c {
			return true
		}
	}
	return false
}

func (s *Server) HasIRCClient(name string) *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client.Name() == name && client.Permissions() == IRC {
			return client
		}
	}
	return nil
}

// gameRegisteredLocked reports whether the exact game instance is still in
// the room list. The caller must hold s.mu.
func (s *Server) gameRegisteredLocked(game *Game) bool {
	for e := s.games.Front(); e != nil; e = e.Next() {
		if e.Value.(*Game) == game {
			return true
		}
	}
	return false
}

func (s *Server) FindClientsToReplace(nonce string, name string) []*Client {
	res := make([]*Client, 0)
	var best *Client = nil

	// Assumptions: There is at most one client where nonce and name match,
	// there may be multiple clients with the same nonce
	s.mu.Lock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client.PendingLogin() != nil {
			// If there already is a replacement pending for this client, there is no use adding
			// it to this list. Either it will be replaced, or it is still active anyway
			continue
		}
		if client.Nonce() == nonce {
			// Nonce is the same so at least it is one connection of this player
			if client.Name() == name {
				// Even the wanted name? Great! Add it to the front of the list later on
				best = client
			} else {
				// Put disconnected clients on the front, (potentially) active ones in the back
				// This way, disconnected clients will be replaced first
				if client.State() == RECENTLY_DISCONNECTED {
					res = append([]*Client{client}, res...)
				} else {
					res = append(res, client)
				}
			}
		}
	}
	s.mu.Unlock()

	if best != nil {
		// If we found a perfect match, push to front
		res = append([]*Client{best}, res...)
	}
	return res
}

func (s *Server) NrActiveClients() int {
	count := 0
	s.mu.Lock()
	for e := s.clients.Front(); e != nil; e = e.Next() {
		if e.Value.(*Client).State() == CONNECTED {
			count++
		}
	}
	s.mu.Unlock()
	return count
}

// snapshotConnectedClients returns the currently connected game/IRC clients
// under the lock. Packet writes are performed outside the lock because they
// can block on the connection buffers.
func (s *Server) snapshotConnectedClients() []*Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make([]*Client, 0, s.clients.Len())
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client.State() == CONNECTED {
			res = append(res, client)
		}
	}
	return res
}

func (s *Server) ForeachActiveClient(callback func(*Client)) {
	for _, client := range s.snapshotConnectedClients() {
		callback(client)
	}
}

func (s *Server) AddKickedClient(c *Client) {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	log.Printf("Kicking IP %v for 5 minutes", ip)
	s.banned.PushBack(&BannedIP{ip, time.Now().Add(5 * time.Minute)})
}

func (s *Server) AddBannedClient(c *Client) {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	log.Printf("Banning IP %v for 24 hours", ip)
	s.banned.PushBack(&BannedIP{ip, time.Now().Add(24 * time.Hour)})
}

func (s *Server) IsBannedClient(c *Client) bool {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	now := time.Now()
	for e := s.banned.Front(); e != nil; {
		entry := e.Value.(*BannedIP)
		e2 := e
		e = e.Next()
		if entry.until.Before(now) {
			log.Printf("IP %v is no longer banned", entry.ip)
			s.banned.Remove(e2)
		} else if entry.ip == ip {
			return true
		}
	}
	return false
}

func (s *Server) AddGame(game *Game) {
	s.mu.Lock()
	if game.id == 0 {
		s.nextGameID++
		game.id = s.nextGameID
	}
	s.games.PushBack(game)
	s.mu.Unlock()
	s.BroadcastToConnectedClients("GAMES_UPDATE")
	s.BroadcastToIrc("A new game " + game.Name() + " was opened by " + game.Host())
}

// CloseGame converges every room-termination path (host leaving, relay
// GameClosed notification, idle reaping, admin removal) to one terminal state:
// the exact game instance is removed from the list, every client still attached
// to that instance has its room affiliation cleared, and exactly one
// GAMES_UPDATE followed by one CLIENTS_UPDATE is broadcast.
//
// It is idempotent and instance based: a repeated call for an already removed
// pointer is a no-op (no duplicate broadcast), and it can never remove a
// different room that happens to reuse the same name. Returns true if this
// call performed the removal.
func (s *Server) CloseGame(game *Game) bool {
	if game == nil {
		return false
	}

	s.mu.Lock()
	var element *list.Element
	for e := s.games.Front(); e != nil; e = e.Next() {
		if e.Value.(*Game) == game {
			element = e
			break
		}
	}
	if element == nil {
		// Already closed (duplicate relay notification, repeated removal, ...).
		s.mu.Unlock()
		return false
	}
	s.games.Remove(element)
	game.closed.Store(true)

	// Detach all members still pointing at this exact instance. The player
	// entries in the lobby must not keep showing a room that is gone.
	for e := s.clients.Front(); e != nil; e = e.Next() {
		client := e.Value.(*Client)
		if client.Game() == game {
			client.game.Store(nil)
		}
	}
	s.mu.Unlock()

	log.Printf("Removing game '%s' (instance %d)", game.Name(), game.ID())
	s.BroadcastToConnectedClients("GAMES_UPDATE")
	s.BroadcastToConnectedClients("CLIENTS_UPDATE")
	return true
}

// RemoveGame is the pointer-based removal entry used by the existing protocol
// handlers and tests. It delegates to the unified, idempotent CloseGame.
func (s *Server) RemoveGame(game *Game) {
	s.CloseGame(game)
}

// CloseGameByName removes the current room with the given name. Relay
// notifications only carry the name, so the current instance is resolved
// under the lock; pointer-based CloseGame then guarantees idempotency.
func (s *Server) CloseGameByName(name string) bool {
	s.mu.Lock()
	var game *Game
	for e := s.games.Front(); e != nil; e = e.Next() {
		if g := e.Value.(*Game); g.Name() == name {
			game = g
			break
		}
	}
	s.mu.Unlock()
	if game == nil {
		return false
	}
	return s.CloseGame(game)
}

func (s *Server) HasGame(name string) *Game {
	s.mu.Lock()
	defer s.mu.Unlock()
	for e := s.games.Front(); e != nil; e = e.Next() {
		game := e.Value.(*Game)
		if game.Name() == name {
			return game
		}
	}
	return nil
}

func (s *Server) NrGames() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.games.Len()
}

// ForeachGame iterates a snapshot of the room list so callbacks may safely
// remove games (the old live iteration could stop early when the current
// element was removed).
func (s *Server) ForeachGame(callback func(*Game)) {
	s.mu.Lock()
	games := make([]*Game, 0, s.games.Len())
	for e := s.games.Front(); e != nil; e = e.Next() {
		games = append(games, e.Value.(*Game))
	}
	s.mu.Unlock()
	for _, game := range games {
		callback(game)
	}
}

func (s *Server) BroadcastToConnectedClients(data ...interface{}) {
	for _, client := range s.snapshotConnectedClients() {
		client.SendPacket(data...)
	}
}

func (s *Server) BroadcastToIrc(message string) {
	s.BroadcastToIrcFromUser(message, "")
}

func (s *Server) BroadcastToIrcFromUser(message, nick string) {
	select {
	case s.irc.messagesToIRC <- Message{
		message: message,
		nick:    nick,
	}:
	default:
		log.Println("Message queue to IRC full")
	}
}

func RunServer(db UserDb, irc *IRCBridgerChannels, hostname string) {
	ln, err := net.Listen("tcp", ":7395")
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()

	C := make(chan ReadWriteCloserWithIp)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				break
			}
			C <- conn
		}
	}()

	server := CreateServerUsing(C, db, irc, hostname)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		log.Printf("Signal received, initiating shutdown")
		server.InitiateShutdown()
	}()

	server.WaitTillShutdown()
}

type RealGamePingerFactory struct {
	server *Server
}

func (gpf RealGamePingerFactory) New(ip string, timeout time.Duration) *GamePinger {
	pinger := &GamePinger{make(chan bool)}

	data := make([]byte, len(NETCMD_METASERVER_PING))
	go func() {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(ip, "7396"), timeout)
		if err != nil {
			pinger.C <- false
			return
		}
		defer conn.Close()

		conn.SetDeadline(time.Now().Add(timeout))
		n, err := conn.Write([]byte(NETCMD_METASERVER_PING))
		if err != nil || n != len(NETCMD_METASERVER_PING) {
			pinger.C <- false
			return
		}

		conn.SetDeadline(time.Now().Add(timeout))
		_, err = conn.Read(data)
		if err != nil || string(data) != NETCMD_METASERVER_PING {
			pinger.C <- false
			return
		}
		pinger.C <- true
	}()

	return pinger
}

func (server *Server) InjectGamePingerFactory(gpf GamePingerFactory) {
	server.gamePingerFactory = gpf
}

func (server *Server) RelayCreateGame(name string, password string) bool {
	if !server.relay.CreateGame(name, password) {
		log.Println("ERROR: Unable to create a game on the relay server. This should not happen")
		return false
	} else {
		return true
	}
}

func (server *Server) RelayRemoveGame(name string) bool {
	if !server.relay.RemoveGame(name) {
		log.Printf("ERROR: Told to remove game %s on relay but unable to do so.", name)
		return false
	} else {
		return true
	}
}

// The relay informs us that the game with the given name has been connected by the host
func (server *Server) GameConnected(name string) {
	log.Printf("Relay notifies us that the host connected to its game '%s'", name)
	game := server.HasGame(name)
	if game == nil {
		log.Printf(" Game '%s' is unknown, might already been closed", name)
		return
	}
	game.SetState(server, CONNECTABLE)
}

// The relay informs us that the game with the given name has been closed.
// Duplicate notifications and notifications for rooms that were already
// removed are swallowed by the idempotent CloseGame path and never produce a
// second broadcast.
func (server *Server) GameClosed(name string) {
	log.Printf("Relay notifies us that the game '%s' has been closed", name)
	if !server.CloseGameByName(name) {
		// The game might have already been deleted when the host has notified us about its end,
		// or a duplicate close notification arrived.
		log.Printf(" Game '%s' is unknown or already closed", name)
	}
}

// SweepIdleGames closes rooms whose last activity is before the cutoff. It is
// the long-inactivity termination path and converges on the same CloseGame
// terminal state as host leave and relay close. Returns the number of rooms
// reaped.
func (s *Server) SweepIdleGames(cutoff time.Time) int {
	var stale []*Game
	s.mu.Lock()
	for e := s.games.Front(); e != nil; e = e.Next() {
		game := e.Value.(*Game)
		if game.TimeLastActivity().Before(cutoff) {
			stale = append(stale, game)
		}
	}
	s.mu.Unlock()

	for _, game := range stale {
		log.Printf("Closing idle game '%s' (last activity at %v)", game.Name(), game.TimeLastActivity().Format("2006-01-02 15:04:05"))
		s.CloseGame(game)
	}
	return len(stale)
}

// cleanupStaleGames reaps rooms that have been inactive for GameIdleTimeout.
func (s *Server) cleanupStaleGames(now time.Time) {
	s.SweepIdleGames(now.Add(-s.GameIdleTimeout()))
}

// cleanupStaleClients removes (non-IRC) clients whose last message is older than
// the safety-net maximum online time.
func (s *Server) cleanupStaleClients(now time.Time, maxOnlineTime time.Duration) {
	removeBefore := now.Add(-maxOnlineTime)
	for _, client := range s.snapshotConnectedClients() {
		if client.Permissions() != IRC && client.TimeLastMessage().Before(removeBefore) {
			log.Printf("Warning: Removing client %v, last activity at %v",
				client.Name(), client.TimeLastMessage().Format("2006-01-02 15:04:05"))
			client.SendPacket("DISCONNECT", "CLIENT_TIMEOUT")
			client.Disconnect(s)
			s.RemoveClient(client)
		}
	}
}

// The current status has been requested over RPC
func (s *Server) Status() *relayinterface.ServerStatus {
	users := 0
	clientsInGames := 0
	for _, c := range s.snapshotConnectedClients() {
		if c.Permissions() != IRC {
			users++
			if c.Game() != nil {
				clientsInGames++
			}
		}
	}
	games := 0
	openGames := 0
	s.mu.Lock()
	for e := s.games.Front(); e != nil; e = e.Next() {
		g := e.Value.(*Game)
		games++
		if g.State() == CONNECTABLE {
			openGames++
		}
	}
	s.mu.Unlock()

	return &relayinterface.ServerStatus{
		NClients:        users,
		NClientsInGames: clientsInGames,
		NGames:          games,
		NOpenGames:      openGames,
	}
}

func (server *Server) GetRelayAddresses() AddressPair {
	return server.relay_address
}

func CreateServerUsing(acceptedConnections chan ReadWriteCloserWithIp, db UserDb, irc *IRCBridgerChannels, hostname string) *Server {
	server := &Server{
		acceptedConnections:    acceptedConnections,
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
		irc:                    irc,
		relay_address:          AddressPair{"", ""},
		banned:                 list.New(),
	}
	// Get the IP addresses of our domain
	ips, err := net.LookupIP(hostname)
	if err != nil {
		log.Fatal("Failed to resolve own hostname")
		return nil
	}
	// Select one IPv4 and one IPv6 address and store them
	// Note: This program assumes that the server supports both IP versions
	for _, ip := range ips {
		if ip.To4() != nil {
			server.relay_address.ipv4 = ip.String()
			continue
		}
		server.relay_address.ipv6 = ip.String()
	}
	if server.relay_address.ipv4 == "" || server.relay_address.ipv6 == "" {
		log.Fatal("Could not get an IPv4 and an IPv6 address for own host")
		return nil
	}
	log.Printf("Using %v and %v as IP addresses of the relay", server.relay_address.ipv4, server.relay_address.ipv6)

	server.relay = relayinterface.NewClientRPC(server)

	server.gamePingerFactory = RealGamePingerFactory{server}
	go func() {
		for {
			select {
			case m := <-irc.messagesFromIRC:
				server.BroadcastToConnectedClients("CHAT", "<IRC> "+m.nick, m.message, "public")
			case nick := <-irc.clientsJoiningIRC:
				old_client := server.HasIRCClient(nick)
				if old_client != nil {
					// Should not happen
					log.Printf("Warning: Told to add IRC client %v which is already listed", nick)
					break
				}
				client := NewIRCClient(nick)
				server.AddClient(client)
				server.BroadcastToConnectedClients("CLIENTS_UPDATE")
			case nick := <-irc.clientsLeavingIRC:
				client := server.HasIRCClient(nick)
				if client != nil {
					server.RemoveClient(client)
					server.BroadcastToConnectedClients("CLIENTS_UPDATE")
				}
			}
		}
	}()
	go server.mainLoop()
	return server
}

func (s *Server) mainLoop() {
	defer s.relay.CloseConnection()
	// Remove (non-IRC) clients and games that are older than this time.
	// Normally, I expect this never to remove anything, except for
	// when bugs / unexpected states make a client/game survive.
	// The timer interval should be so big that it is unrealistic for
	// clients/games to stay online for so long
	maxOnlineTime := 7 * 24 * time.Hour
	cleanupTicker := time.NewTicker(maxOnlineTime)
	defer cleanupTicker.Stop()
	for {
		select {
		case conn, ok := <-s.acceptedConnections:
			if !ok {
				return
			}
			// The client will register itself if it feels the need.
			go DealWithNewConnection(conn, s)
		case <-s.shutdownServer:
			for _, c := range s.snapshotConnectedClients() {
				c.Disconnect(s)
				s.RemoveClient(c)
			}
			close(s.acceptedConnections)
			s.serverHasShutdown <- true
			return
		case <-cleanupTicker.C:
			now := time.Now()
			// Games have to be checked before clients so the GAMES_UPDATE
			// message does not get lost when a client is forced to reconnect
			s.cleanupStaleGames(now)
			s.cleanupStaleClients(now, maxOnlineTime)
		}
	}
}
