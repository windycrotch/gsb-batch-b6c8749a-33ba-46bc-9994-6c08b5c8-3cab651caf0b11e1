// server.go defines Server and manages listener startup and shutdown.

package server

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Server manages the self-hosted tunnel server.
// holds the state of the server and handles incoming connections.
type Server struct {
	domain            string
	controlPort       int           // port for client connections
	publicPort        int           // port for public http connections
	token             string        // auth token required for tunnel registry(optional)
	controlTimeout    time.Duration // after this duration of no client activity, connection is closed
	handshakeTimeout  time.Duration
	maxHandshakeBytes int
	tunnels           sync.Map
	controlListener   net.Listener
	publicListener    net.Listener
	ready             chan struct{}

	// registryMu serialises subdomain ownership changes (registration, takeover,
	// cleanup) against routing decisions in the public proxy.
	registryMu sync.RWMutex
	// generation is a monotonically increasing session id. Every control
	// registration gets its own generation so that an old session's cleanup can
	// never evict a newer session that took the same subdomain over.
	generation atomic.Uint64
	// stopping is set before listeners are closed so late requests can be
	// rejected deterministically even if they reach ServeHTTP directly.
	stopping atomic.Bool
	stopOnce sync.Once
	// activeConns tracks every accepted control-plane socket. They are closed
	// on shutdown even if they are still in the middle of a handshake.
	activeConns sync.Map
}

const (
	defaultDataConnBuffer   = 10
	defaultControlTimeout   = 60 * time.Second // after this duration of no client activity, connection is closed
	defaultHandshakeTimeout = 5 * time.Second
	maxHandshakeBytes       = 4 * 1024 // 4kb max handshake otherwise it can lead to buffer overflow
)

// sessionState is shared by every copy of a ClientConnection so that
// closeSession is idempotent even though ClientConnection values are copied
// out of the sync.Map.
type sessionState struct {
	closed chan struct{}
	once   sync.Once

	mu sync.Mutex
	// activeData tracks data sockets that are currently being used by a public
	// request (popped off the pool). They are closed when the session retires.
	activeData map[net.Conn]struct{}
}

func newSessionState() *sessionState {
	return &sessionState{
		closed:     make(chan struct{}),
		activeData: make(map[net.Conn]struct{}),
	}
}

// ClientConnection represents a connected client.
// A single control registration is one "generation" of a subdomain: if the
// client reconnects and re-registers the same subdomain, the new generation
// takes ownership and the previous one may only tear down its own sockets.
type ClientConnection struct {
	conn          net.Conn
	subdomain     string
	dataConns     chan net.Conn
	sessionSecret string
	generation    uint64
	// state is closed when the session is retired (takeover, cleanup or
	// shutdown) so that in-flight routers and parked data sockets stop using it.
	state *sessionState
}

// closeSession signals that this generation no longer owns the subdomain.
func (c ClientConnection) closeSession() {
	if c.state == nil {
		return
	}
	c.state.once.Do(func() { close(c.state.closed) })
}

// isRetired reports whether closeSession has been called for this generation.
func (c ClientConnection) isRetired() bool {
	if c.state == nil {
		return true
	}
	select {
	case <-c.state.closed:
		return true
	default:
		return false
	}
}

// trackActiveData records a data socket that was handed to a public request so
// that retiring the session also closes it mid-flight.
func (c ClientConnection) trackActiveData(conn net.Conn) bool {
	if c.state == nil {
		return false
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	if c.isRetired() {
		return false
	}
	c.state.activeData[conn] = struct{}{}
	return true
}

// untrackActiveData removes a data socket from the in-flight set.
func (c ClientConnection) untrackActiveData(conn net.Conn) {
	if c.state == nil {
		return
	}
	c.state.mu.Lock()
	delete(c.state.activeData, conn)
	c.state.mu.Unlock()
}

// closeActiveData closes every in-flight data socket of this generation.
func (c ClientConnection) closeActiveData() {
	if c.state == nil {
		return
	}
	c.state.mu.Lock()
	conns := make([]net.Conn, 0, len(c.state.activeData))
	for conn := range c.state.activeData {
		conns = append(conns, conn)
	}
	c.state.activeData = make(map[net.Conn]struct{})
	c.state.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// retire fully retires this generation: signals closure, closes queued and
// in-flight data sockets, and closes the control socket.
func (c ClientConnection) retire() {
	c.closeSession()
	c.drainDataConnections()
	c.closeActiveData()
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

// drainDataConnections closes every data socket still queued for this session.
func (c ClientConnection) drainDataConnections() {
	for {
		select {
		case conn := <-c.dataConns:
			if conn != nil {
				conn.Close()
			}
		default:
			return
		}
	}
}

// NewServer creates a new server.
func NewServer(domain string, controlPort, publicPort int) *Server {
	return &Server{
		domain:            domain, // e.g. localtunnel.me
		controlPort:       controlPort,
		publicPort:        publicPort,
		controlTimeout:    defaultControlTimeout,
		handshakeTimeout:  defaultHandshakeTimeout,
		maxHandshakeBytes: maxHandshakeBytes,
		ready:             make(chan struct{}), // Used by Listeners to signal readiness.
	}
}

func (s *Server) WithToken(token string) *Server {
	s.token = strings.TrimSpace(token)
	return s
}

// Start runs the server. It blocks until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {

	// 1. Bind the control listener
	ctrlAddr := fmt.Sprintf(":%d", s.controlPort)
	ctrlLn, err := net.Listen("tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("failed to bind control server to port %d: %w", s.controlPort, err)
	}
	s.controlListener = ctrlLn

	// 2. Bind public listener
	pubAddr := fmt.Sprintf(":%d", s.publicPort)
	pubLn, err := net.Listen("tcp", pubAddr)

	if err != nil {
		s.controlListener.Close()
		return fmt.Errorf("failed to bind public server to port %d: %w", s.publicPort, err)
	}
	s.publicListener = pubLn

	// 3. Signal ready
	close(s.ready)

	// 4. Setup error channel to catch startup/runtime errors
	errChan := make(chan error, 2)

	// start control plane
	go func() {

		if err := s.startControlPlane(); err != nil {
			errChan <- err
		}
	}()

	// start public server
	go func() {
		if err := s.startPublicServer(); err != nil {
			errChan <- err
		}
	}()

	// Wait for either error or ctx to be done
	select {
	case err := <-errChan:
		_ = s.Stop()
		return err
	case <-ctx.Done():
		return s.Stop()
	}
}

// Ready returns a channel that is closed when the server is ready.
func (s *Server) Ready() <-chan struct{} {
	return s.ready
}

// Stop gracefully shuts down the server.
// Order matters: mark stopping first (so no new public request is served),
// close listeners, then tear down every registered session together with its
// queued data sockets and any socket still in a handshake.
func (s *Server) Stop() error {
	var err error
	s.stopOnce.Do(func() {
		s.stopping.Store(true)

		if s.controlListener != nil {
			if cerr := s.controlListener.Close(); cerr != nil && !s.isClosed(cerr) {
				err = cerr
			}
		}
		if s.publicListener != nil {
			if cerr := s.publicListener.Close(); cerr != nil && !s.isClosed(cerr) {
				err = cerr
			}
		}

		// Retire all sessions: removes them from the routing table, closes their
		// control sockets and drops every data connection still queued.
		s.retireAllSessions()

		// Close sockets that were accepted but not yet registered (e.g. a slow
		// handshake) so shutdown does not leave goroutines blocked on reads.
		s.activeConns.Range(func(key, _ any) bool {
			if conn, ok := key.(net.Conn); ok {
				_ = conn.Close()
			}
			s.activeConns.Delete(key)
			return true
		})
	})
	return err
}

// retireAllSessions atomically empties the routing table, retiring each
// session (closing its control socket and queued data connections).
func (s *Server) retireAllSessions() {
	s.registryMu.Lock()
	defer s.registryMu.Unlock()

	s.tunnels.Range(func(key, value any) bool {
		s.tunnels.Delete(key)
		if client, ok := value.(ClientConnection); ok {
			client.retire()
		}
		return true
	})
}

// acquireSession looks up the live session that owns the subdomain.
// The returned boolean is false when the subdomain is unknown, the server is
// shutting down, or the session has been retired by a newer generation.
func (s *Server) acquireSession(subdomain string) (ClientConnection, bool) {
	s.registryMu.RLock()
	defer s.registryMu.RUnlock()

	if s.stopping.Load() {
		return ClientConnection{}, false
	}
	val, ok := s.tunnels.Load(subdomain)
	if !ok {
		return ClientConnection{}, false
	}
	client, ok := val.(ClientConnection)
	if !ok || client.state == nil {
		return ClientConnection{}, false
	}
	if client.isRetired() {
		// Session was retired concurrently; treat as not found.
		return ClientConnection{}, false
	}
	return client, true
}

// sessionOwns reports whether client is still the current owner of its
// subdomain. Used to make sure a data socket obtained from one generation is
// not dispatched after another generation took the subdomain over.
func (s *Server) sessionOwns(client ClientConnection) bool {
	if s.stopping.Load() {
		return false
	}
	s.registryMu.RLock()
	defer s.registryMu.RUnlock()

	val, ok := s.tunnels.Load(client.subdomain)
	if !ok {
		return false
	}
	current, ok := val.(ClientConnection)
	if !ok || current.generation != client.generation {
		return false
	}
	return !client.isRetired()
}

// PublicURL returns the public URL a visitor uses for the given subdomain.
func (s *Server) PublicURL(subdomain string) string {
	port := s.publicPort
	if port == 0 && s.publicListener != nil {
		// Ephemeral port chosen by the OS (mostly used by tests).
		if addr, ok := s.publicListener.Addr().(*net.TCPAddr); ok {
			port = addr.Port
		}
	}
	return fmt.Sprintf("http://%s.%s:%d", subdomain, s.domain, port)
}

// PublicAddr returns the address the public HTTP listener is bound to.
// Returns an empty string if the server has not started.
func (s *Server) PublicAddr() string {
	if s.publicListener == nil {
		return ""
	}
	return s.publicListener.Addr().String()
}

// SessionCount reports how many subdomains are currently registered.
func (s *Server) SessionCount() int {
	n := 0
	s.tunnels.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// ParkedDataCount reports how many data connections are queued for subdomain.
func (s *Server) ParkedDataCount(subdomain string) int {
	val, ok := s.tunnels.Load(subdomain)
	if !ok {
		return 0
	}
	client, ok := val.(ClientConnection)
	if !ok {
		return 0
	}
	return len(client.dataConns)
}

// ControlAddr returns the address of the control plane.
func (s *Server) ControlAddr() string {
	if s.controlListener == nil {
		return ""
	}
	return s.controlListener.Addr().String()
}

// SetControlTimeout sets the read deadline for the control connection.
func (s *Server) SetControlTimeout(d time.Duration) {
	s.controlTimeout = d
}

// SetHandshakeTimeout sets the handshake timeout.
func (s *Server) SetHandshakeTimeout(d time.Duration) {
	s.handshakeTimeout = d
}
