package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/kernelshard/expose/internal/pool"
	"github.com/kernelshard/expose/internal/server/protocol"
)

const (
	defaultMaxDataConnections = 10
	clientMaxDataConnections  = 30
	dataConnRetryDelay        = 500 * time.Millisecond
)

// SelfHosted implements the Provider interface that connects to self-hosted expose server.
type SelfHosted struct {
	serverAddr string // e.g: tunnel.mysite.com:7890
	subdomain  string
	token      string

	mu sync.RWMutex
	// session is the live client session generation. Every successful Connect
	// replaces it with a new one; all goroutines (heartbeat, control watcher,
	// data-connection pool) capture the session they belong to and stop as soon
	// as it is retired, so a stale pool can never feed the new session.
	session *clientSession
	// publicURL is the URL of the current session.
	publicURL      string
	connected      bool
	maxConnections int
}

// clientSession is one control registration on the client side. It owns the
// control socket and every data socket dialed for that registration; retiring
// it closes all of them so nothing leaks into the next session.
type clientSession struct {
	ctx context.Context
	// cancel stops the session's goroutines.
	cancel  context.CancelFunc
	control net.Conn
	// subdomain and secret are fixed at registration so a data socket dialed
	// by this session always carries its own generation's credentials, even if
	// a newer session replaced this one mid-dial.
	subdomain string
	secret    string

	mu        sync.Mutex
	dataConns map[net.Conn]struct{}
	closed    bool
}

func newClientSession(ctx context.Context, cancel context.CancelFunc, control net.Conn, subdomain, secret string) *clientSession {
	return &clientSession{
		ctx:       ctx,
		cancel:    cancel,
		control:   control,
		subdomain: subdomain,
		secret:    secret,
		dataConns: make(map[net.Conn]struct{}),
	}
}

// track registers a data socket with the session. It reports false when the
// session has already been retired, in which case the socket must be closed.
func (cs *clientSession) track(conn net.Conn) bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.closed {
		return false
	}
	cs.dataConns[conn] = struct{}{}
	return true
}

func (cs *clientSession) untrack(conn net.Conn) {
	cs.mu.Lock()
	_, ok := cs.dataConns[conn]
	if ok {
		delete(cs.dataConns, conn)
	}
	cs.mu.Unlock()
	if ok {
		_ = conn.Close()
	}
}

// close retires the session: cancels its context, closes the control socket and
// every data socket still owned by it.
func (cs *clientSession) close() {
	cs.mu.Lock()
	if cs.closed {
		cs.mu.Unlock()
		return
	}
	cs.closed = true
	conns := make([]net.Conn, 0, len(cs.dataConns))
	for conn := range cs.dataConns {
		conns = append(conns, conn)
	}
	cs.dataConns = nil
	control := cs.control
	cs.mu.Unlock()

	cs.cancel()
	if control != nil {
		_ = control.Close()
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// NewSelfHosted creates a new self-hosted provider.
// publicURL and connected will be set after the first connection.
// serverAddr is the address of the control plane. eg. localhost:7890
// subdomain is the requested subdomain. empty = random subdomain
func NewSelfHosted(serverAddr string, subdomain string) *SelfHosted {
	return &SelfHosted{
		serverAddr: serverAddr,
		subdomain:  subdomain,
	}
}

func (s *SelfHosted) WithToken(token string) *SelfHosted {
	s.token = strings.TrimSpace(token)
	return s
}

// Name returns the name of the provider.
func (s *SelfHosted) Name() string {
	return "selfhosted"
}

// startHeartBeat periodically pings the server to keep the control connection alive.
// It is bound to one session: when the control connection drops the session is
// ended, which also stops the data-connection pool.
func (s *SelfHosted) startHeartBeat(sess *clientSession) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-sess.ctx.Done():
			return
		case <-ticker.C:
			if _, err := sess.control.Write([]byte("PING\n")); err != nil {
				fmt.Printf("[selfhosted] control connection lost: %v\n", err)
				s.endSession(sess)
				return
			}
		}
	}
}

// watchControl detects the server closing the control connection (or the
// session ending) and tears the session down so no further data sockets are
// dialed for a tunnel that no longer exists on the server.
func (s *SelfHosted) watchControl(sess *clientSession) {
	buf := make([]byte, 512)
	for {
		_, err := sess.control.Read(buf)
		if err != nil {
			select {
			case <-sess.ctx.Done():
				// session was closed locally; nothing to do
			default:
				fmt.Printf("[selfhosted] control connection lost: %v\n", err)
				s.endSession(sess)
			}
			return
		}
	}
}

// endSession retires the given session. It is a no-op when a newer session has
// already replaced it, so a stale goroutine can never close the live control
// connection of a reconnected client.
func (s *SelfHosted) endSession(sess *clientSession) {
	s.mu.Lock()
	if s.session != sess {
		s.mu.Unlock()
		return
	}
	s.session = nil
	s.connected = false
	s.publicURL = ""
	s.mu.Unlock()

	sess.close()
}

// Connect establishes a connection to the self-hosted server.
// It sends a registration request and returns the public URL & set connection to
// conn to user for further use.
// Calling Connect after Close (or after a lost control connection) starts a
// fresh session; any leftovers of the previous one are retired first.
func (s *SelfHosted) Connect(ctx context.Context, localPort int) (string, error) {
	// Retire a previous session before starting a new one: its data-connection
	// pool and heartbeat must not keep running against the new session.
	s.mu.Lock()
	prev := s.session
	s.session = nil
	s.connected = false
	s.publicURL = ""
	s.mu.Unlock()
	if prev != nil {
		prev.close()
	}

	// 1. Connect to server control plane
	conn, err := net.Dial("tcp", s.serverAddr)
	if err != nil {
		return "", fmt.Errorf("failed to connect to server %w", err)
	}

	// 2. Send registration request
	req := protocol.TunnelRequest{
		Type:      protocol.TypeControl,
		Subdomain: s.subdomain,
		Token:     s.token,
	}

	if err := json.NewEncoder(conn).Encode(req); err != nil {
		conn.Close()
		return "", err
	}
	// 3. Read server response (we expect a RegisterResponse) which contains the public URL
	var resp protocol.TunnelResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		conn.Close()
		return "", err
	}

	if resp.Error != "" {
		conn.Close()
		return "", fmt.Errorf("server error: %s", resp.Error)
	}

	maxConns := defaultMaxDataConnections
	if resp.MaxConnections > 0 {
		maxConns = min(resp.MaxConnections, clientMaxDataConnections)
	}

	// 4. Store state and start a new session generation
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	sess := newClientSession(sessionCtx, sessionCancel, conn, resp.Subdomain, resp.SessionSecret)

	s.mu.Lock()
	s.session = sess
	s.publicURL = resp.PublicURL
	s.subdomain = resp.Subdomain
	s.connected = true
	s.maxConnections = maxConns
	s.mu.Unlock()

	// 5. Open data connections, one per slot advertised by the server
	go s.openDataConnections(sess, localPort, maxConns)
	// 6. Start heartbeat to keep connection alive
	go s.startHeartBeat(sess)
	// 7. Watch for the server closing the control connection
	go s.watchControl(sess)

	return resp.PublicURL, nil
}

// IsConnected returns true if the provider is connected to the server.
func (s *SelfHosted) IsConnected() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connected
}

// PublicURL returns the public URL of the tunnel. e.g format: http://subdomain.domain.com:port
func (s *SelfHosted) PublicURL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.publicURL
}

// Close disconnects the tunnel and cleans up resources.
// The provider can be used again by calling Connect afterwards.
func (s *SelfHosted) Close() error {
	s.mu.Lock()
	sess := s.session
	s.session = nil
	s.connected = false
	s.publicURL = ""
	s.mu.Unlock()

	if sess != nil {
		sess.close()
	}
	return nil
}

// openDataConnections starts exactly one data-connection worker per slot
// advertised by the server, so the pool size always matches the server limit.
func (s *SelfHosted) openDataConnections(sess *clientSession, localPort, maxConns int) {
	for range maxConns {
		go s.handleDataConnection(sess, localPort)
	}
}

// handleDataConnection maintains a single data connection slot for the session.
func (s *SelfHosted) handleDataConnection(sess *clientSession, localPort int) {
	for {
		select {
		case <-sess.ctx.Done():
			return
		default:
		}

		conn, err := s.dialDataConn(sess)
		if err != nil {
			select {
			case <-sess.ctx.Done():
				return
			case <-time.After(dataConnRetryDelay):
				continue // try again after a short backoff
			}
		}
		s.proxyRequest(sess, conn, localPort)

		// After serving one visitor the slot re-dials unless the session ended.
		select {
		case <-sess.ctx.Done():
			return
		default:
		}
	}
}

// dialDataConn dials to the server and gets a net.Conn or an error.
// Every data socket is stamped with the session secret of the generation it
// belongs to; a socket dialed by an old session is rejected by the server even
// if it arrives after a new session has registered the subdomain.
func (s *SelfHosted) dialDataConn(sess *clientSession) (net.Conn, error) {
	var dialer net.Dialer

	serverConn, err := dialer.DialContext(sess.ctx, "tcp", s.serverAddr)
	if err != nil {
		return nil, err
	}

	if !sess.track(serverConn) {
		serverConn.Close()
		return nil, fmt.Errorf("session ended")
	}

	s.mu.RLock()
	localSession := s.session
	s.mu.RUnlock()

	if localSession != sess {
		// The session was replaced while dialing; never register a socket for
		// a retired generation.
		sess.untrack(serverConn)
		return nil, fmt.Errorf("session ended")
	}

	// Credentials are bound to the session, not read from shared provider state,
	// so an old pool can never stamp a socket with the new session's secret.
	dataReq := protocol.TunnelRequest{
		Type:          protocol.TypeData,
		Subdomain:     sess.subdomain,
		SessionSecret: sess.secret,
	}
	if err := json.NewEncoder(serverConn).Encode(dataReq); err != nil {
		sess.untrack(serverConn)
		return nil, err
	}

	return serverConn, nil
}

// proxyRequest proxies traffic bidirectionally between the tunnel and the local server.
func (s *SelfHosted) proxyRequest(sess *clientSession, tunnelConn net.Conn, localPort int) {
	defer sess.untrack(tunnelConn)

	// 1. Defer local dial: wait for visitor request bytes to arrive over the tunnel.
	// This prevents holding open idle connections to localhost and avoids log spam
	// if the local app hasn't been started yet.
	buf := make([]byte, 4*1024)
	n, err := tunnelConn.Read(buf)
	if err != nil {
		return

	}

	localAddr := fmt.Sprintf("localhost:%d", localPort)
	var dialer net.Dialer
	localConn, err := dialer.DialContext(sess.ctx, "tcp", localAddr)
	if err != nil {
		if sess.ctx.Err() == nil {
			fmt.Printf("[selfhosted] failed to connect to localhost:%d: %v\n", localPort, err)
			resp := fmt.Sprintf(
				"HTTP/1.1 502 Bad Gateway\r\n"+
					"Content-Type: text/html\r\n"+
					"Connection: close\r\n\r\n"+
					"<html><body><h2>502 Bad Gateway</h2><p>Failed to connect to localhost:%d - is your server running?</p></body></html>\n",
				localPort,
			)
			_, _ = tunnelConn.Write([]byte(resp))
		}
		return
	}
	defer localConn.Close()

	// 2. Forward the initial chunk of the request (already read into buf) to the local app.
	if _, err := localConn.Write(buf[:n]); err != nil {
		return
	}

	var wg sync.WaitGroup

	// Forward request: stays open until tunnel closes or response completes
	wg.Go(func() {
		_, _ = pool.Copy(localConn, tunnelConn)
		localConn.Close()
	})

	// Forward response: when local server finishes (EOF), closing tunnelConn
	// intentionally unblocks the reader above
	wg.Go(func() {
		_, _ = pool.Copy(tunnelConn, localConn)
		tunnelConn.Close()
	})

	wg.Wait()
}
