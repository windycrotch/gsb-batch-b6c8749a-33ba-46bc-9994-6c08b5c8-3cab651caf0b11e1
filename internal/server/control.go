// control.go handles the client control plane (registration, data-conn parking, heartbeats).

package server

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/kernelshard/expose/internal/server/protocol"
)

// errServerStopping is returned when a registration arrives while the server
// is shutting down.
var errServerStopping = errors.New("server is shutting down")

// isClosed checks if the error is due to listener being closed.
func (s *Server) isClosed(err error) bool {
	return errors.Is(err, net.ErrClosed)
}

// startControlPlane accepts incoming client connections (registrations and data sockets)
// and dispatches each to handleControlConnection in a separate goroutine.
func (s *Server) startControlPlane() error {
	fmt.Printf("Control plane listening on %s\n", s.controlListener.Addr().String())

	for {
		conn, err := s.controlListener.Accept()
		if err != nil {
			if s.isClosed(err) {
				return nil // Graceful shutdown
			}
			return err
		}
		go s.handleControlConnection(conn)
	}
}

// registerSubdomain reserves a custom or random subdomain for a new client and
// returns the assigned name and session secret.
func (s *Server) registerSubdomain(conn net.Conn, requested string) (string, string, error) {
	sub, secret, _, err := s.registerSession(conn, requested)
	return sub, secret, err
}

// registerSession reserves a custom or random subdomain for a new client.
// It assigns a fresh session generation and stores the session in the tunnels
// map. Registering a subdomain that is currently owned by an older session is a
// takeover: the old generation is retired (its queued data sockets are closed)
// and the new generation becomes the owner immediately, so a reconnecting
// client is never blocked by a stale session that has not timed out yet.
func (s *Server) registerSession(conn net.Conn, requested string) (string, string, uint64, error) {
	secret, err := generateSessionSecret()
	if err != nil {
		return "", "", 0, err
	}

	subdomain := strings.ToLower(strings.TrimSpace(requested))
	if subdomain != "" {
		if err := ValidateSubdomain(subdomain); err != nil {
			return "", "", 0, err
		}

		gen, err := s.claimSubdomain(subdomain, conn, secret)
		if err != nil {
			return "", "", 0, err
		}
		return subdomain, secret, gen, nil
	}

	// generate random subdomain, retry 5 times in case of collision
	for range 5 {
		sub, err := GenerateReadableSubdomain()
		if err != nil {
			return "", "", 0, err
		}
		gen, claimed, err := s.tryClaimRandomSubdomain(sub, conn, secret)
		if err != nil {
			return "", "", 0, err
		}
		if claimed {
			return sub, secret, gen, nil
		}
	}

	return "", "", 0, fmt.Errorf("failed to generate unique subdomain")
}

// claimSubdomain installs a new generation for subdomain, retiring any previous
// owner so its cleanup can no longer affect the new session.
func (s *Server) claimSubdomain(subdomain string, conn net.Conn, secret string) (uint64, error) {
	s.registryMu.Lock()
	defer s.registryMu.Unlock()

	if s.stopping.Load() {
		return 0, errServerStopping
	}

	gen := s.generation.Add(1)
	if old, ok := s.tunnels.Load(subdomain); ok {
		if oldClient, ok := old.(ClientConnection); ok {
			// Takeover: retire the previous generation. It may still have its
			// control socket and pooled data sockets open; close them now so
			// they are never dispatched to public visitors again.
			oldClient.retire()
		}
	}

	s.tunnels.Store(subdomain, ClientConnection{
		conn:          conn,
		subdomain:     subdomain,
		dataConns:     make(chan net.Conn, defaultDataConnBuffer),
		sessionSecret: secret,
		generation:    gen,
		state:         newSessionState(),
	})
	return gen, nil
}

// tryClaimRandomSubdomain claims sub only when it is free. A collision simply
// makes the caller retry with another random name.
func (s *Server) tryClaimRandomSubdomain(sub string, conn net.Conn, secret string) (uint64, bool, error) {
	s.registryMu.Lock()
	defer s.registryMu.Unlock()

	if s.stopping.Load() {
		return 0, false, errServerStopping
	}
	if _, exists := s.tunnels.Load(sub); exists {
		return 0, false, nil
	}

	gen := s.generation.Add(1)
	s.tunnels.Store(sub, ClientConnection{
		conn:          conn,
		subdomain:     sub,
		dataConns:     make(chan net.Conn, defaultDataConnBuffer),
		sessionSecret: secret,
		generation:    gen,
		state:         newSessionState(),
	})
	return gen, true, nil
}

// cleanupSession removes the session only if it is still the current owner of
// the subdomain. When a newer generation has taken the subdomain over, this is
// a no-op: the old session may only reclaim resources that belong to itself.
func (s *Server) cleanupSession(subdomain string, generation uint64) {
	s.registryMu.Lock()
	val, ok := s.tunnels.Load(subdomain)
	if ok {
		if client, ok := val.(ClientConnection); ok && client.generation == generation {
			s.tunnels.Delete(subdomain)
			client.retire()
		}
	}
	s.registryMu.Unlock()
}

// handleControlConnection processes an incoming client socket.
// It handles two distinct connection types:
//  1. Data connection (TypeData): stores the socket in the tenant's dataConns buffer
//     for proxying incoming public HTTP visitors.
//  2. Control connection (default): registers the subdomain, replies with the public URL,
//     and stays open to monitor client lifecycle and detect disconnects.
func (s *Server) handleControlConnection(conn net.Conn) {
	// Track the socket so shutdown can close handshakes still in progress.
	s.activeConns.Store(conn, struct{}{})
	defer s.activeConns.Delete(conn)

	req, err := s.readHandshake(conn)
	if err != nil {
		conn.Close()
		return
	}

	if req.Type == protocol.TypeData {
		s.parkDataConnection(conn, req)
		return
	}

	s.handleControlRegistration(conn, req)
}

func (s *Server) readHandshake(conn net.Conn) (protocol.TunnelRequest, error) {
	_ = conn.SetReadDeadline(time.Now().Add(s.handshakeTimeout))
	limitedReader := io.LimitReader(conn, int64(s.maxHandshakeBytes))

	var req protocol.TunnelRequest
	if err := json.NewDecoder(limitedReader).Decode(&req); err != nil {
		return protocol.TunnelRequest{}, err
	}

	_ = conn.SetReadDeadline(time.Time{})
	return req, nil
}

func (s *Server) parkDataConnection(conn net.Conn, req protocol.TunnelRequest) {
	// The read lock is held across the secret check and the channel send so a
	// takeover or shutdown (both of which need the write lock) cannot retire
	// the session between validating it and parking a socket in its pool.
	s.registryMu.RLock()
	defer s.registryMu.RUnlock()

	if s.stopping.Load() {
		conn.Close() // Server shutting down
		return
	}

	val, ok := s.tunnels.Load(req.Subdomain)
	if !ok {
		conn.Close() // Subdomain not registered, reject
		return
	}
	client := val.(ClientConnection)
	if client.isRetired() {
		conn.Close() // Session generation already retired
		return
	}

	// Verify that this data socket holds the secret for this generation of the tunnel.
	// A socket dialed by the previous client session must never be handed to the
	// new session's public traffic.
	if subtle.ConstantTimeCompare([]byte(req.SessionSecret), []byte(client.sessionSecret)) != 1 {
		conn.Close() // Invalid/stale session secret
		return
	}

	select {
	case client.dataConns <- conn:
		return // Parked in tenant's pool
	default:
		conn.Close() // Buffer full (10 sockets already waiting), drop excess
		return
	}
}

func (s *Server) handleControlRegistration(conn net.Conn, req protocol.TunnelRequest) {
	defer conn.Close()

	if s.token != "" {
		matchedVal := subtle.ConstantTimeCompare([]byte(req.Token), []byte(s.token))
		if matchedVal != 1 {
			errUnauthorizedResp := protocol.TunnelResponse{Error: protocol.ErrUnauthorized}
			_ = json.NewEncoder(conn).Encode(&errUnauthorizedResp)
			return
		}
	}

	subdomain, sessionSecret, generation, err := s.registerSession(conn, req.Subdomain)
	if err != nil {
		_ = json.NewEncoder(conn).Encode(protocol.TunnelResponse{Error: err.Error()})
		return
	}

	// Cleanup is generation-aware: if a newer session took this subdomain over
	// while we were alive, this only tears down our own generation.
	defer s.cleanupSession(subdomain, generation)

	publicURL := s.PublicURL(subdomain)
	resp := protocol.TunnelResponse{
		Subdomain:      subdomain,
		PublicURL:      publicURL,
		SessionSecret:  sessionSecret,
		MaxConnections: defaultDataConnBuffer,
	}
	if err := json.NewEncoder(conn).Encode(resp); err != nil {
		return
	}

	s.monitorHeartbeat(conn)
}

func (s *Server) monitorHeartbeat(conn net.Conn) {
	buf := make([]byte, 1024)

	// keeping connection alive to detect disconnects
	// for other cases like ping we try to read again to check
	// that the connection is still alive
	for {
		_ = conn.SetReadDeadline(time.Now().Add(s.controlTimeout))
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

func generateSessionSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
