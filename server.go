package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/esrrhs/gohome/common"
	"github.com/esrrhs/gohome/loggo"
	"github.com/esrrhs/gohome/network"
)

// DefaultDrainTimeout is the default maximum time the server waits for
// already accepted connections to finish on their own after a shutdown
// signal. It is documented in the README command-line table.
const DefaultDrainTimeout = 30 * time.Second

// dialTimeout bounds the time spent establishing the upstream TCP connection.
const dialTimeout = 10 * time.Second

// forceCloseGrace is how long Shutdown waits for force-closed sessions to run
// their teardown and accounting after the drain deadline expires.
const forceCloseGrace = 2 * time.Second

// drainProgressInterval controls how often an in-progress drain logs the
// number of connections still active.
const drainProgressInterval = 5 * time.Second

// RFC 1928 SOCKS5 reply codes (REP field).
const (
	socksRepGeneralFailure     byte = 0x01
	socksRepNetworkUnreachable byte = 0x03
	socksRepHostUnreachable    byte = 0x04
	socksRepConnectionRefused  byte = 0x05
)

// Winsock error codes returned by Go's net package on Windows. On other
// platforms these numeric values never appear as syscall.Errno values, so
// matching them unconditionally is safe and keeps the mapping portable.
const (
	wsaENETUNREACH  = syscall.Errno(10051)
	wsaEHOSTUNREACH = syscall.Errno(10065)
	wsaECONNREFUSED = syscall.Errno(10061)
	wsaETIMEDOUT    = syscall.Errno(10060)
)

// Canonical POSIX errno numbers. The named syscall constants already cover
// them on Unix; the numeric aliases keep the mapping (and its tests)
// well-defined on Windows where syscall.ECONNREFUSED is an invented value.
const (
	posixENETUNREACH  = syscall.Errno(101)
	posixEHOSTUNREACH = syscall.Errno(113)
	posixECONNREFUSED = syscall.Errno(111)
	posixETIMEDOUT    = syscall.Errno(110)
)

// Stats is the immutable-ish accounting snapshot of a Server.
type Stats struct {
	// Accepted is the total number of TCP connections accepted by the listener.
	Accepted int64
	// Finished is the number of accepted sessions that reached their own end
	// (handshake/request/dial failure or completed forwarding) before the
	// drain deadline decided their outcome.
	Finished int64
	// ForcedClosed is the number of sessions still active when the drain
	// deadline expired and were forcibly closed.
	ForcedClosed int64
	// Active is the number of sessions whose handler has not fully returned
	// and accounted yet.
	Active int64
}

// connSession is the lifecycle handle for one accepted client connection.
// It is the single owner of the connection's accounting: the bidirectional
// copy goroutines never touch the manager, so the two transfer directions
// can close sockets without double-counting or zeroing the active count.
type connSession struct {
	client *net.TCPConn

	targetMu sync.Mutex
	target   net.Conn

	// completeOnce guarantees the manager is settled exactly once even if
	// the handler and the forced-close path race.
	completeOnce sync.Once

	// forceMarked is guarded by connManager.mu (see forceCloseAll/complete).
	forceMarked bool
}

// setTarget registers the dialed upstream connection so a forced shutdown can
// close it as well. It is a no-op on a nil session (the untracked process
// wrapper used by the legacy tests).
func (s *connSession) setTarget(target net.Conn) {
	if s == nil {
		return
	}
	s.targetMu.Lock()
	s.target = target
	s.targetMu.Unlock()
}

// closeConnections closes both the client and (if dialed) upstream sockets.
// Closing an already-closed connection is harmless.
func (s *connSession) closeConnections() {
	if s == nil {
		return
	}
	_ = s.client.Close()
	s.targetMu.Lock()
	target := s.target
	s.targetMu.Unlock()
	if target != nil {
		_ = target.Close()
	}
}

// connManager keeps exact per-connection accounting and the active WaitGroup
// used by the drain wait. Every accepted connection is registered exactly
// once and completed exactly once.
type connManager struct {
	mu       sync.Mutex
	sessions map[*connSession]struct{}

	accepted     int64
	finished     int64
	forcedClosed int64
	active       int64

	wg sync.WaitGroup
}

func newConnManager() *connManager {
	return &connManager{sessions: make(map[*connSession]struct{})}
}

// register counts a freshly accepted connection and returns its session.
// The WaitGroup delta happens before the session goroutine is started.
func (m *connManager) register(client *net.TCPConn) *connSession {
	s := &connSession{client: client}
	m.mu.Lock()
	m.sessions[s] = struct{}{}
	m.accepted++
	m.active++
	m.mu.Unlock()
	m.wg.Add(1)
	return s
}

// complete settles a session exactly once. The terminal bucket is decided by
// the same mutex that forceCloseAll uses to mark timeout victims, so a session
// is counted as either finished or forced-closed, never both and never neither.
func (m *connManager) complete(s *connSession) {
	s.completeOnce.Do(func() {
		m.mu.Lock()
		delete(m.sessions, s)
		m.active--
		if !s.forceMarked {
			m.finished++
		}
		m.mu.Unlock()
		m.wg.Done()
	})
}

// Stats returns a consistent snapshot of the counters.
func (m *connManager) stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Stats{
		Accepted:     m.accepted,
		Finished:     m.finished,
		ForcedClosed: m.forcedClosed,
		Active:       m.active,
	}
}

// waitIdle blocks until every registered session has completed or ctx fires.
func (m *connManager) waitIdle(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// forceCloseAll marks every session still tracked as timeout-forced, counts
// them in the forced bucket exactly once, and closes their sockets. The
// bucket decision and the map snapshot are serialized with complete().
func (m *connManager) forceCloseAll() []*connSession {
	m.mu.Lock()
	victims := make([]*connSession, 0, len(m.sessions))
	for s := range m.sessions {
		if s.forceMarked {
			continue
		}
		s.forceMarked = true
		m.forcedClosed++
		victims = append(victims, s)
	}
	m.mu.Unlock()

	for _, s := range victims {
		s.closeConnections()
	}
	return victims
}

// Server owns the listening socket, the per-connection manager and the
// shutdown state machine. It is the testable, signal-independent core of
// the proxy: main() wires OS signals to Shutdown, while tests drive the same
// entry points directly.
type Server struct {
	user         string
	password     string
	drainTimeout time.Duration

	ln  *net.TCPListener
	mgr *connManager

	serveDone     chan struct{} // closed once the accept loop has exited
	acceptStopped chan struct{} // closed once the listener is closed and accepts stopped
	shutdownDone  chan struct{} // closed once the drain + summary are finished

	shutdownOnce sync.Once
}

// NewServer resolves addr and starts listening immediately. A non-positive
// drainTimeout falls back to DefaultDrainTimeout.
func NewServer(addr, user, password string, drainTimeout time.Duration) (*Server, error) {
	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("resolve listen addr %q: %w", addr, err)
	}
	ln, err := net.ListenTCP("tcp", tcpAddr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", tcpAddr.String(), err)
	}
	if drainTimeout <= 0 {
		drainTimeout = DefaultDrainTimeout
	}
	return &Server{
		user:          user,
		password:      password,
		drainTimeout:  drainTimeout,
		ln:            ln,
		mgr:           newConnManager(),
		serveDone:     make(chan struct{}),
		acceptStopped: make(chan struct{}),
		shutdownDone:  make(chan struct{}),
	}, nil
}

// Addr returns the actual listening address (useful with port :0).
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Listener exposes the underlying listener for advanced callers/tests.
func (s *Server) Listener() *net.TCPListener { return s.ln }

// Stats returns the current connection accounting snapshot.
func (s *Server) Stats() Stats { return s.mgr.stats() }

// AcceptStopped is closed after Shutdown has closed the listener and the
// accept loop has fully stopped. From that point on new TCP connections are
// refused by the OS.
func (s *Server) AcceptStopped() <-chan struct{} { return s.acceptStopped }

// ShutdownDone is closed after the drain completed, any timeout force-close
// happened and the summary log was emitted.
func (s *Server) ShutdownDone() <-chan struct{} { return s.shutdownDone }

// Serve runs the accept loop until the listener is closed. Every accepted
// connection is registered with the manager and handled in its own goroutine.
func (s *Server) Serve() error {
	defer close(s.serveDone)

	loggo.Info("listen ok %s", s.ln.Addr().String())

	for {
		conn, err := s.ln.AcceptTCP()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				loggo.Info("listener closed, accept loop stopped")
				return nil
			}
			loggo.Error("accept tcp: %s", err)
			continue
		}

		sess := s.mgr.register(conn)
		go s.runSession(sess)
	}
}

func (s *Server) runSession(sess *connSession) {
	defer common.CrashLog()
	defer s.mgr.complete(sess)
	handleConnection(sess.client, s.user, s.password, sess)
}

// Shutdown performs the observable drain exactly once and blocks until the
// whole shutdown sequence (including the summary) is finished. It is safe to
// call concurrently or repeatedly; later callers wait for the first run.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.runShutdown()
		close(s.shutdownDone)
	})
	<-s.shutdownDone
}

func (s *Server) runShutdown() {
	// 1. Stop accepting immediately. Closing the listening socket makes the
	//    kernel reject new TCP connections (connection refused / RST) rather
	//    than silently queueing or accepting them.
	if err := s.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		loggo.Error("close listener during shutdown: %s", err)
	}
	<-s.serveDone // no further connection can be registered

	close(s.acceptStopped)
	loggo.Info("shutdown: listener closed, new connections rejected; draining active connections for up to %s", s.drainTimeout)

	// 2. Wait for existing connections to finish on their own, bounded by the
	//    configurable drain ceiling.
	st := s.mgr.stats()
	loggo.Info("drain start: accepted=%d active=%d", st.Accepted, st.Active)

	stopProgress := make(chan struct{})
	go s.logDrainProgress(stopProgress)

	ctx, cancel := context.WithTimeout(context.Background(), s.drainTimeout)
	err := s.mgr.waitIdle(ctx)
	cancel()
	close(stopProgress)

	if err != nil && errors.Is(err, context.DeadlineExceeded) {
		st = s.mgr.stats()
		loggo.Warn("drain ceiling %s reached with active=%d; force-closing remaining connections", s.drainTimeout, st.Active)

		victims := s.mgr.forceCloseAll()
		loggo.Info("force-close issued for %d timed-out connection(s)", len(victims))

		// Let the closed sockets unwind the relay goroutines and finish the
		// exactly-once accounting before printing the final summary.
		graceCtx, graceCancel := context.WithTimeout(context.Background(), forceCloseGrace)
		_ = s.mgr.waitIdle(graceCtx)
		graceCancel()
	} else if err != nil {
		loggo.Error("drain wait returned unexpected error: %s", err)
	} else {
		st = s.mgr.stats()
		loggo.Info("drain complete: all %d accepted connection(s) ended before the ceiling", st.Accepted)
	}

	// 3. Final summary. The invariant accepted == finished + forced_closed
	//    always holds because the two terminal buckets are decided under the
	//    manager lock with a single classification per session.
	final := s.mgr.stats()
	summary := formatShutdownSummary(final)
	loggo.Info("%s", summary)
	// Plain stdout mirror so the summary is observable even if log printing
	// is disabled via flags or log configuration changes.
	fmt.Printf("%s\n", summary)
}

func (s *Server) logDrainProgress(stop <-chan struct{}) {
	ticker := time.NewTicker(drainProgressInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			st := s.mgr.stats()
			loggo.Info("drain in progress: active=%d accepted=%d finished=%d forced_closed=%d",
				st.Active, st.Accepted, st.Finished, st.ForcedClosed)
		case <-stop:
			return
		}
	}
}

// formatShutdownSummary renders the canonical, machine-parseable summary line.
func formatShutdownSummary(st Stats) string {
	return fmt.Sprintf("socksserver shutdown summary: accepted=%d finished=%d forced_closed=%d active=%d",
		st.Accepted, st.Finished, st.ForcedClosed, st.Active)
}

// process is the legacy per-connection entry point retained for the existing
// in-package tests/helpers that drive their own accept loop. It runs the same
// lifecycle handler as Server sessions but without manager accounting.
func process(conn *net.TCPConn, user string, password string) {
	defer common.CrashLog()
	handleConnection(conn, user, password, nil)
}

// handleConnection runs one SOCKS5 client connection through the full
// lifecycle: handshake -> request parse -> upstream dial -> reply -> relay.
// Every exit path closes the client exactly through this function's ownership
// (sockets may be closed more than once safely); accounting, when sess is
// non-nil, is settled exactly once by Server.runSession.
func handleConnection(client *net.TCPConn, user, password string, sess *connSession) {
	clientAddr := client.RemoteAddr().String()

	if err := network.Sock5HandshakeBy(client, user, password); err != nil {
		loggo.Error("socks handshake from %s: %s", clientAddr, err)
		_ = client.Close()
		return
	}

	_, targetAddr, err := network.Sock5GetRequest(client)
	if err != nil {
		loggo.Error("error getting socks request from %s: %s", clientAddr, err)
		_ = client.Close()
		return
	}

	loggo.Info("accept new sock5 conn: %s -> %s", clientAddr, targetAddr)

	// Dial the upstream BEFORE sending the SOCKS connect reply. This way a
	// target that is unreachable/refused yields a proper RFC 1928 failure
	// reply instead of a success reply followed by a reset.
	target, err := net.DialTimeout("tcp", targetAddr, dialTimeout)
	if err != nil {
		loggo.Info("direct local tcp dial fail: %s -> %s", clientAddr, targetAddr)
		rep := socksReplyCodeForDialError(err)
		if werr := network.Sock5SendConnectReply(client, rep, ""); werr != nil {
			loggo.Error("send socks failure reply to %s: %s", clientAddr, werr)
		}
		_ = client.Close()
		return
	}
	defer target.Close()
	sess.setTarget(target)

	// Upstream is reachable: now report success (bound address is the local
	// side of the upstream connection, an IPv4/IPv6 socket address that
	// keeps the reply at the fixed 10-byte IPv4 shape for loopback targets).
	if err := network.Sock5SendConnectReply(client, socksRepSuccess, target.LocalAddr().String()); err != nil {
		loggo.Error("send connection confirmation to %s: %s", clientAddr, err)
		_ = client.Close()
		return
	}

	targetAddrStr := target.RemoteAddr().String()
	loggo.Info("client accept new direct local tcp ok %s -> %s", clientAddr, targetAddrStr)

	relay(client, target, clientAddr, targetAddrStr)
}

const socksRepSuccess byte = 0x00

// socksReplyCodeForDialError maps a dial failure to an RFC 1928 REP code.
func socksReplyCodeForDialError(err error) byte {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.ECONNREFUSED, posixECONNREFUSED, wsaECONNREFUSED:
			return socksRepConnectionRefused
		case syscall.ENETUNREACH, posixENETUNREACH, wsaENETUNREACH:
			return socksRepNetworkUnreachable
		case syscall.EHOSTUNREACH, posixEHOSTUNREACH, wsaEHOSTUNREACH:
			return socksRepHostUnreachable
		case syscall.ETIMEDOUT, posixETIMEDOUT, wsaETIMEDOUT:
			return socksRepHostUnreachable
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return socksRepHostUnreachable
	}
	return socksRepGeneralFailure
}

// relay bridges both directions until both copy goroutines have stopped,
// then closes both endpoints. The two transfer calls each close their source
// and destination when their direction ends, which unblocks the opposite
// copy; WaitGroup makes relay return only after full teardown.
func relay(client net.Conn, target net.Conn, clientAddr, targetAddr string) {
	defer common.CrashLog()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		transfer(target, client, clientAddr, targetAddr)
	}()
	go func() {
		defer wg.Done()
		transfer(client, target, targetAddr, clientAddr)
	}()

	wg.Wait()

	_ = client.Close()
	_ = target.Close()
	loggo.Info("client relay finished %s <-> %s", clientAddr, targetAddr)
}

// transfer copies bytes source -> destination until EOF or error and then
// closes both endpoints. Two instances (one per direction) form the full
// duplex forwarding path; closing both ends on one direction's exit is what
// makes the other direction terminate promptly.
func transfer(destination io.WriteCloser, source io.ReadCloser, dst string, src string) {
	defer common.CrashLog()

	defer destination.Close()
	defer source.Close()
	loggo.Info("client begin transfer from %s -> %s", src, dst)
	_, _ = io.Copy(destination, source)
	loggo.Info("client end transfer from %s -> %s", src, dst)
}
