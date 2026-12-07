package tcp

/**
 * server.go - proxy server implementation
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yyyar/gobetween/balance"
	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/server/modules/access"
	"github.com/yyyar/gobetween/server/scheduler"
	"github.com/yyyar/gobetween/stats"
	"github.com/yyyar/gobetween/utils"
	"github.com/yyyar/gobetween/utils/proxyprotocol"
	tlsutil "github.com/yyyar/gobetween/utils/tls"
	"github.com/yyyar/gobetween/utils/tls/sni"
)

/**
 * Server listens for client connections and
 * proxies it to backends
 */
type Server struct {

	/* Server friendly name */
	name string

	/* Listener */
	listener net.Listener

	/* Configuration */
	cfg config.Server

	/* Scheduler deals with discovery, balancing and healthchecks */
	scheduler scheduler.Scheduler

	/* Current clients connection (owned by the event loop goroutine) */
	clients map[string]net.Conn

	/* Stats handler */
	statsHandler *stats.Handler

	/* ----- shutdown / drain lifecycle ----- */

	/* draining is set when shutdown begins; new connections and new backend
	 * slot reservations are rejected while it is set. */
	draining atomic.Bool

	/* stopOnce makes Stop() idempotent and runs the drain sequence once. */
	stopOnce sync.Once

	/* stopped is closed by the event loop after it has exited. */
	stopped chan struct{}

	/* stopSignal asks the event loop to exit after draining is complete. */
	stopSignal chan struct{}

	/* beginDrain is a request/ack channel used to transition the event loop
	 * into draining state serialized with connection registration. */
	beginDrain chan chan struct{}

	/* dropAll is a request/ack channel asking the event loop to close every
	 * tracked client connection (force close at grace expiry). */
	dropAll chan chan struct{}

	/* sessionWg tracks the per-connection handler goroutines (including the
	 * disconnect handoff). Stop waits on it after force-closing so that all
	 * backend slot releases have been handed to the scheduler. */
	sessionWg sync.WaitGroup

	/* dialCtx/cancel bound backend dials: pending dials are canceled when
	 * the grace period expires (or immediately when grace is 0), so a dial
	 * stuck on an unreachable backend cannot make Stop wait forever. */
	dialCtx    context.Context
	dialCancel context.CancelFunc

	/* rejected counts new connections rejected by capacity exhaustion
	 * (all backends at max_connections or the server max_connections). */
	rejected atomic.Uint64

	/* ----- channels ----- */

	/* Channel for new connections */
	connect chan (*core.TcpContext)

	/* Channel for dropping connections or connectons to drop */
	disconnect chan (net.Conn)

	/* Tls config used to connect to backends */
	backendsTlsConfg *tls.Config

	/* Tls config used for incoming connections */
	tlsConfig *tls.Config

	/* Get certificate filled by external service */
	GetCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)

	/* ----- modules ----- */

	/* Access module checks if client is allowed to connect */
	access *access.Access
}

/**
 * Creates new server instance
 */
func New(name string, cfg config.Server) (*Server, error) {

	log := logging.For("server")

	var err error = nil
	statsHandler := stats.NewHandler(name)

	dialCtx, dialCancel := context.WithCancel(context.Background())

	// Create server
	server := &Server{
		name:         name,
		cfg:          cfg,
		stopped:      make(chan struct{}),
		stopSignal:   make(chan struct{}),
		beginDrain:   make(chan chan struct{}),
		dropAll:      make(chan chan struct{}),
		disconnect:   make(chan net.Conn),
		connect:      make(chan *core.TcpContext),
		clients:      make(map[string]net.Conn),
		statsHandler: statsHandler,
		dialCtx:      dialCtx,
		dialCancel:   dialCancel,
		scheduler: scheduler.Scheduler{
			Balancer:     balance.New(cfg.Sni, cfg.Balance),
			Discovery:    discovery.New(cfg.Discovery.Kind, *cfg.Discovery),
			Healthcheck:  healthcheck.New(cfg.Healthcheck.Kind, *cfg.Healthcheck),
			StatsHandler: statsHandler,
		},
	}

	/* Add access if needed */
	if cfg.Access != nil {
		server.access, err = access.NewAccess(cfg.Access)
		if err != nil {
			dialCancel()
			return nil, err
		}
	}

	/* Add tls configs if needed */

	server.backendsTlsConfg, err = tlsutil.MakeBackendTLSConfig(cfg.BackendsTls)
	if err != nil {
		dialCancel()
		return nil, err
	}

	log.Info("Creating '", name, "': ", cfg.Bind, " ", cfg.Balance, " ", cfg.Discovery.Kind, " ", cfg.Healthcheck.Kind)

	return server, nil
}

/**
 * Returns current server configuration
 */
func (this *Server) Cfg() config.Server {
	return this.cfg
}

/**
 * Name returns the server's friendly name (also used as the stats handler key).
 */
func (this *Server) Name() string {
	return this.name
}

/**
 * Backends returns a consistent snapshot of the scheduled backends with their
 * current stats (active and reserved slot counts).
 */
func (this *Server) Backends() []core.Backend {
	return this.scheduler.BackendsSnapshot()
}

/**
 * ListenerAddr returns the address the server is listening on, or nil
 * before Start/Listen has succeeded.
 */
func (this *Server) ListenerAddr() net.Addr {
	if this.listener == nil {
		return nil
	}
	return this.listener.Addr()
}

/**
 * RejectedConnections returns the number of new connections rejected because
 * no backend slot was available (all backends reached max_connections) or
 * because the server-level max_connections was reached.
 */
func (this *Server) RejectedConnections() uint64 {
	return this.rejected.Load()
}

/**
 * DrainTimeout returns the configured graceful shutdown grace period.
 * A zero value means all connections are closed immediately on Stop.
 */
func (this *Server) DrainTimeout() time.Duration {
	if this.cfg.DrainTimeout == nil {
		return 0
	}
	return utils.ParseDurationOrDefault(*this.cfg.DrainTimeout, 0)
}

/**
 * Start server
 */
func (this *Server) Start() error {

	var err error
	this.tlsConfig, err = tlsutil.MakeTlsConfig(this.cfg.Tls, this.GetCertificate)
	if err != nil {
		return err
	}

	go this.eventLoop()

	// Start stats handler
	this.statsHandler.Start()

	// Start scheduler
	this.scheduler.Start()

	// Start listening
	if err := this.Listen(); err != nil {
		this.Stop()
		return err
	}

	return nil
}

/**
 * eventLoop serializes all access to the clients map and drives the
 * connection lifecycle channels.
 */
func (this *Server) eventLoop() {

	for {
		select {
		case client := <-this.disconnect:
			this.HandleClientDisconnect(client)

		case ctx := <-this.connect:
			this.HandleClientConnect(ctx)

		case ack := <-this.beginDrain:
			// Enter draining state on the event loop goroutine so that the
			// transition is serialized with HandleClientConnect: every
			// connect handled after this point sees draining == true.
			this.draining.Store(true)
			this.scheduler.BeginDrain()
			if this.listener != nil {
				_ = this.listener.Close()
			}
			close(ack)

		case done := <-this.dropAll:
			this.closeTrackedClients()
			close(done)

		case <-this.stopSignal:
			// Defensive final cleanup. In the normal Stop() sequence the
			// drain has already waited for sessions and force-closed their
			// connections before this signal is sent.
			if this.listener != nil {
				_ = this.listener.Close()
			}
			this.closeTrackedClients()
			this.clients = make(map[string]net.Conn)
			close(this.stopped)
			return
		}
	}
}

/**
 * closeTrackedClients closes every client connection currently tracked in
 * the clients map. Must be called from the event loop goroutine (or via the
 * dropAll request).
 */
func (this *Server) closeTrackedClients() {
	for _, conn := range this.clients {
		_ = conn.Close()
	}
}

/**
 * requestCloseAllClients asks the event loop to close all tracked client
 * connections and waits until the loop has done so.
 */
func (this *Server) requestCloseAllClients() {
	done := make(chan struct{})
	this.dropAll <- done
	<-done
}

/**
 * Handle client disconnection
 */
func (this *Server) HandleClientDisconnect(client net.Conn) {
	_ = client.Close()
	delete(this.clients, client.RemoteAddr().String())
	this.statsHandler.Connections <- uint(len(this.clients))
}

/**
 * Handle new client connection
 */
func (this *Server) HandleClientConnect(ctx *core.TcpContext) {
	client := ctx.Conn
	log := logging.For("server")

	// Shutdown has started: reject new connections immediately instead of
	// registering them and letting them hang through the drain sequence.
	if this.draining.Load() {
		log.Warn("Rejecting connection during shutdown: ", client.RemoteAddr())
		_ = client.Close()
		return
	}

	if *this.cfg.MaxConnections != 0 && len(this.clients) >= *this.cfg.MaxConnections {
		log.Warn("Too many connections to ", this.cfg.Bind)
		this.recordRejected()
		_ = client.Close()
		return
	}

	this.clients[client.RemoteAddr().String()] = client
	this.statsHandler.Connections <- uint(len(this.clients))

	this.sessionWg.Add(1)
	go func() {
		defer this.sessionWg.Done()
		this.handle(ctx)
		this.disconnect <- client
	}()
}

/**
 * recordRejected bumps the observable rejection counter (local atomic and
 * stats handler / metrics). It is called for connections refused because no
 * backend slot was available or because the server connection cap was hit.
 */
func (this *Server) recordRejected() {
	this.rejected.Add(1)
	this.statsHandler.Rejected <- 1
	metrics.IncServerRejected(this.name, 1)
}

/**
 * Stop the server with graceful drain:
 *
 *  1. Transition the event loop into draining state and close the listener,
 *     so no new connections are accepted and no new backend slots are
 *     reserved.
 *  2. Give already forwarded connections up to DrainTimeout to finish
 *     naturally; they keep sending/receiving during the window.
 *  3. When the grace period expires (or immediately when it is 0), close
 *     all still-open connections (and cancel pending backend dials), which
 *     releases the reserved/active backend slots through the normal
 *     connection lifecycle.
 *  4. Wait for all session handlers to finish, then stop the event loop,
 *     scheduler and stats.
 *
 * Stop returns after the grace period has elapsed (or as soon as all
 * sessions finished); it never waits indefinitely. It is safe to call
 * concurrently and repeated calls are no-ops.
 */
func (this *Server) Stop() {

	log := logging.For("server.Listen")

	this.stopOnce.Do(func() {

		log.Info("Stopping ", this.name)

		// 1. Begin draining on the event loop: rejects new connections,
		//    tells the scheduler not to reserve new slots, closes listener.
		ack := make(chan struct{})
		this.beginDrain <- ack
		<-ack

		// 2./3. Wait for natural completion within the grace window, then
		//    force-close remaining sessions at the deadline.
		this.drainActiveSessions(this.DrainTimeout())

		// Release dial context resources (any pending dial was already
		// canceled at the force-close step).
		this.dialCancel()

		// 4. Stop the event loop and wait for it to exit. All session
		//    handler goroutines have already completed (sessionWg), so all
		//    slot release ops have been handed to the scheduler.
		close(this.stopSignal)
		<-this.stopped

		this.scheduler.Stop()
		this.statsHandler.Stop()

		log.Info("Stopped ", this.name)
	})

	// Concurrent/repeated callers wait until the shutdown sequence finished.
	<-this.stopped
}

/**
 * drainActiveSessions implements the grace-period drain.
 *
 * For grace > 0 it waits until either all sessions finish on their own or
 * the grace timer fires. At the deadline (and immediately for grace == 0)
 * it force-closes remaining client connections and cancels pending dials,
 * then waits for session handlers to release their backend slots.
 */
func (this *Server) drainActiveSessions(grace time.Duration) {

	if grace <= 0 {
		// Grace period disabled: close everything immediately.
		this.dialCancel()
		this.requestCloseAllClients()
		this.sessionWg.Wait()
		return
	}

	allDone := make(chan struct{})
	go func() {
		this.sessionWg.Wait()
		close(allDone)
	}()

	timer := time.NewTimer(grace)

	select {
	case <-allDone:
		// Every forwarded connection ended naturally within the grace window.
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return

	case <-timer.C:
		// Grace expired: force-close connections still being forwarded and
		// unblock any backend dial still in progress.
		this.dialCancel()
		this.requestCloseAllClients()
		this.sessionWg.Wait()
	}
}

func (this *Server) wrap(conn net.Conn, sniEnabled bool) {
	log := logging.For("server.Listen.wrap")

	var hostname string
	var err error

	if this.draining.Load() {
		_ = conn.Close()
		return
	}

	if sniEnabled {
		var sniConn net.Conn
		sniConn, hostname, err = sni.Sniff(conn, utils.ParseDurationOrDefault(this.cfg.Sni.ReadTimeout, time.Second*2))

		if err != nil {
			log.Error("Failed to get / parse ClientHello for sni: ", err)
			conn.Close()
			return
		}

		conn = sniConn
	}

	if this.tlsConfig != nil {
		conn = tls.Server(conn, this.tlsConfig)
	}

	ctx := &core.TcpContext{
		Hostname: hostname,
		Conn:     conn,
	}

	select {
	case this.connect <- ctx:
	case <-this.stopped:
		// Event loop has exited during shutdown; never leave the connection
		// hanging without a receiver.
		_ = conn.Close()
	}
}

/**
 * Listen on specified port for a connections
 */
func (this *Server) Listen() (err error) {

	log := logging.For("server.Listen")

	// create tcp listener
	this.listener, err = net.Listen("tcp", this.cfg.Bind)

	if err != nil {
		log.Error("Error starting ", this.cfg.Protocol+" server: ", err)
		return err
	}

	sniEnabled := this.cfg.Sni != nil

	go func() {
		for {
			conn, err := this.listener.Accept()

			if err != nil {
				// Expected when Stop closes the listener; do not log it as
				// an error and stop accepting.
				if !errors.Is(err, net.ErrClosed) && !this.draining.Load() {
					log.Error(err)
				}
				return
			}

			// Race guard: the listener may have been closed and draining
			// flipped while Accept was returning this connection.
			if this.draining.Load() {
				_ = conn.Close()
				return
			}

			go this.wrap(conn, sniEnabled)
		}
	}()

	return nil
}

/**
 * Handle incoming connection and prox it to backend
 */
func (this *Server) handle(ctx *core.TcpContext) {
	clientConn := ctx.Conn
	log := logging.For("server.handle [" + this.cfg.Bind + "]")

	/* Check access if needed */
	if this.access != nil {
		if !this.access.Allows(&clientConn.RemoteAddr().(*net.TCPAddr).IP) {
			log.Debug("Client disallowed to connect ", clientConn.RemoteAddr())
			clientConn.Close()
			return
		}
	}

	/* Stop may have started while this connection was queued; the scheduler
	 * gate is authoritative, but check locally to fail fast. */
	if this.draining.Load() {
		log.Debug("Rejecting connection because server is stopping: ", clientConn.RemoteAddr())
		return
	}

	log.Debug("Accepted ", clientConn.RemoteAddr(), " -> ", this.listener.Addr())

	/* Find out backend for proxying. TakeBackend atomically filters by
	 * available slots (active + reserved) and reserves one slot for this
	 * connection until dial succeeds or fails. */
	var err error
	backend, err := this.scheduler.TakeBackend(ctx)
	if err != nil {
		if errors.Is(err, scheduler.ErrDraining) || this.draining.Load() {
			log.Debug("Connection rejected during shutdown: ", clientConn.RemoteAddr(), ": ", err)
		} else {
			log.Warn("No backend available for ", clientConn.RemoteAddr(), ": ", err)
			this.recordRejected()
		}
		return
	}

	/* Connect to backend. The slot reserved by TakeBackend stays occupied
	 * across this dial. The dial context is canceled when the drain force
	 * closes sessions, bounding shutdown on stuck dials. */
	dialTimeout := utils.ParseDurationOrDefault(*this.cfg.BackendConnectionTimeout, 0)
	dialer := &net.Dialer{Timeout: dialTimeout}

	var backendConn net.Conn

	if this.cfg.BackendsTls != nil {
		// Use tls.Dialer.DialContext so a TLS backend dial is also bounded
		// by the dial timeout and canceled when the drain force-closes.
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    this.backendsTlsConfg,
		}
		backendConn, err = tlsDialer.DialContext(this.dialCtx, "tcp", backend.Address())

	} else {
		backendConn, err = dialer.DialContext(this.dialCtx, "tcp", backend.Address())
	}

	if err != nil {
		// Dial failed: release the reservation taken at election time so
		// the slot is immediately usable by other connections.
		this.scheduler.IncrementRefused(*backend)
		this.scheduler.ReleaseReservation(*backend)
		log.Error(err)
		return
	}

	// Dial succeeded: convert the reservation into an established active
	// connection; the deferred decrement releases the slot when proxying ends
	// (including when the drain force-closes the connection).
	this.scheduler.ConfirmConnection(*backend)
	defer this.scheduler.DecrementConnection(*backend)

	/* Send proxy protocol header if configured */
	if this.cfg.ProxyProtocol != nil {
		switch this.cfg.ProxyProtocol.Version {
		case "1":
			log.Debug("Sending proxy_protocol v1 header ", clientConn.RemoteAddr(), " -> ", this.listener.Addr(), " -> ", backendConn.RemoteAddr())
			err := proxyprotocol.SendProxyProtocolV1(clientConn, backendConn)
			if err != nil {
				log.Error(err)
				return
			}
		default:
			log.Error("Unsupported proxy_protocol version " + this.cfg.ProxyProtocol.Version + ", aborting connection")
			return
		}
	}

	/* ----- Stat proxying ----- */

	log.Debug("Begin ", clientConn.RemoteAddr(), " -> ", this.listener.Addr(), " -> ", backendConn.RemoteAddr())
	cs := proxy(clientConn, backendConn, utils.ParseDurationOrDefault(*this.cfg.BackendIdleTimeout, 0))
	bs := proxy(backendConn, clientConn, utils.ParseDurationOrDefault(*this.cfg.ClientIdleTimeout, 0))

	isTx, isRx := true, true
	for isTx || isRx {
		select {
		case s, ok := <-cs:
			isRx = ok
			if !ok {
				cs = nil
				continue
			}
			this.scheduler.IncrementRx(*backend, s.CountWrite)
		case s, ok := <-bs:
			isTx = ok
			if !ok {
				bs = nil
				continue
			}
			this.scheduler.IncrementTx(*backend, s.CountWrite)
		}
	}

	log.Debug("End ", clientConn.RemoteAddr(), " -> ", this.listener.Addr(), " -> ", backendConn.RemoteAddr())
}
