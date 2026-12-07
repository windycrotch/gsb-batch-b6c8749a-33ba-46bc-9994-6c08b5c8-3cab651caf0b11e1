// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package internal

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"

	"github.com/apache/pulsar-client-go/pulsar/log"
)

var (
	// ErrConnectionPoolClosed is returned by GetConnection once the pool has
	// been closed. It is distinct from connectivity failures so callers can
	// tell a shutdown from an unreachable broker.
	ErrConnectionPoolClosed = errors.New("connection pool is closed")

	// ErrAllHostsUnreachable is wrapped by *AllHostsUnreachableError when a
	// connection round tried every configured candidate host and none became
	// ready. It distinguishes runtime connectivity exhaustion from
	// configuration validation errors (pulsar.InvalidConfiguration).
	ErrAllHostsUnreachable = errors.New("all configured broker hosts are unreachable")
)

// HostAttemptError records the failure of one candidate host during a
// multi-host connection round.
type HostAttemptError struct {
	Host string
	Err  error
}

func (e *HostAttemptError) Error() string {
	return fmt.Sprintf("host %s: %v", e.Host, e.Err)
}

// Unwrap exposes the underlying establishment error.
func (e *HostAttemptError) Unwrap() error {
	return e.Err
}

// AllHostsUnreachableError is returned when a connection attempt traversed
// every candidate host in ServiceHosts order and none became ready.
type AllHostsUnreachableError struct {
	// LogicalAddr is the logical address the connection round was started for.
	LogicalAddr string

	// Attempts contains one entry per tried host, in the order they were dialed.
	Attempts []HostAttemptError
}

func (e *AllHostsUnreachableError) Error() string {
	var b strings.Builder
	// The "connection error" prefix preserves the long-standing error text
	// returned when a connection could not be established; existing callers
	// match on that substring. The typed value and ErrAllHostsUnreachable
	// sentinel still distinguish host exhaustion from configuration errors.
	fmt.Fprintf(&b, "connection error: %v (logical address %q)", ErrAllHostsUnreachable, e.LogicalAddr)
	for i := range e.Attempts {
		fmt.Fprintf(&b, "; %s", e.Attempts[i].Error())
	}
	return b.String()
}

// Unwrap exposes every per-host failure so errors.Is/errors.As can reach the
// individual dial/handshake causes.
func (e *AllHostsUnreachableError) Unwrap() []error {
	errs := make([]error, len(e.Attempts))
	for i := range e.Attempts {
		errs[i] = &e.Attempts[i]
	}
	return errs
}

// Is makes errors.Is(err, ErrAllHostsUnreachable) succeed.
func (e *AllHostsUnreachableError) Is(target error) bool {
	return target == ErrAllHostsUnreachable
}

// ConnectionPool is a interface of connection pool.
type ConnectionPool interface {
	// GetConnection get a connection from ConnectionPool.
	GetConnection(logicalAddr *url.URL, physicalAddr *url.URL, keySuffix int32) (Connection, error)

	// GetConnections get all connections in the pool.
	GetConnections() map[string]Connection

	// GenerateRoundRobinIndex generates a round-robin index.
	GenerateRoundRobinIndex() int32

	// Close all the connections in the pool
	Close()
}

// dialGroup is the single-flight future shared by concurrent GetConnection
// calls for the same pool key. Its conn/err fields are written by the leader
// before readyCh is closed, and read by followers only after receiving from
// readyCh, so the channel close publishes the result.
type dialGroup struct {
	readyCh chan struct{}
	conn    *connection
	err     error

	// current is the connection the leader is currently establishing. It is
	// guarded by the pool lock so Close can interrupt an in-flight attempt.
	current *connection
}

func newDialGroup() *dialGroup {
	return &dialGroup{readyCh: make(chan struct{})}
}

// finish publishes the round result and wakes every follower. The caller must
// hold the pool lock so the result is published atomically with the pool state.
func (g *dialGroup) finish(conn *connection, err error) {
	g.conn = conn
	g.err = err
	close(g.readyCh)
}

type connectionPool struct {
	sync.Mutex
	connections map[string]*connection
	// dials holds the in-flight connection rounds keyed by the same pool key
	// used for connections, so concurrent callers share one host switch.
	dials map[string]*dialGroup

	connectionTimeout     time.Duration
	tlsOptions            *TLSOptions
	auth                  auth.Provider
	maxConnectionsPerHost uint32
	roundRobinCnt         uint32
	keepAliveInterval     time.Duration

	// serviceHosts is the ordered, normalized "host:port" list parsed from the
	// client ServiceURL (PulsarServiceURI.ServiceHosts). It is empty for pools
	// that only ever dial the physical address passed to GetConnection,
	// preserving the historical single-host behavior.
	serviceHosts []string

	closeCh   chan struct{}
	closed    bool
	cleanupWG sync.WaitGroup

	metrics     *Metrics
	log         log.Logger
	description string
}

// NewConnectionPool init connection pool. An optional ordered host list may be
// passed to enable failover across the hosts of a multi-host ServiceURL; when
// omitted the pool only ever dials the physical address given to GetConnection.
func NewConnectionPool(
	tlsOptions *TLSOptions,
	auth auth.Provider,
	connectionTimeout time.Duration,
	keepAliveInterval time.Duration,
	maxConnectionsPerHost int,
	logger log.Logger,
	metrics *Metrics,
	description string,
	connectionMaxIdleTime time.Duration,
	serviceHosts ...[]string) ConnectionPool {
	var hosts []string
	if len(serviceHosts) > 0 {
		hosts = serviceHosts[0]
	}
	p := newConnectionPool(tlsOptions, auth, connectionTimeout, keepAliveInterval,
		maxConnectionsPerHost, logger, metrics, description, hosts)
	p.startCleanupTask(connectionMaxIdleTime)
	return p
}

// NewConnectionPoolWithHosts init a connection pool that knows the ordered
// host list of a multi-host ServiceURL. When GetConnection receives a physical
// address that belongs to that list, it switches to the next hosts in
// ServiceHosts order if the requested one cannot be established.
func NewConnectionPoolWithHosts(
	tlsOptions *TLSOptions,
	auth auth.Provider,
	connectionTimeout time.Duration,
	keepAliveInterval time.Duration,
	maxConnectionsPerHost int,
	logger log.Logger,
	metrics *Metrics,
	description string,
	connectionMaxIdleTime time.Duration,
	serviceHosts []string) ConnectionPool {
	return NewConnectionPool(tlsOptions, auth, connectionTimeout, keepAliveInterval,
		maxConnectionsPerHost, logger, metrics, description, connectionMaxIdleTime, serviceHosts)
}

func newConnectionPool(
	tlsOptions *TLSOptions,
	authProvider auth.Provider,
	connectionTimeout time.Duration,
	keepAliveInterval time.Duration,
	maxConnectionsPerHost int,
	logger log.Logger,
	metrics *Metrics,
	description string,
	serviceHosts []string) *connectionPool {
	hosts := make([]string, 0, len(serviceHosts))
	for _, h := range serviceHosts {
		if h != "" {
			hosts = append(hosts, h)
		}
	}
	return &connectionPool{
		connections:           make(map[string]*connection),
		dials:                 make(map[string]*dialGroup),
		tlsOptions:            tlsOptions,
		auth:                  authProvider,
		connectionTimeout:     connectionTimeout,
		maxConnectionsPerHost: uint32(maxConnectionsPerHost),
		keepAliveInterval:     keepAliveInterval,
		serviceHosts:          hosts,
		log:                   logger,
		metrics:               metrics,
		closeCh:               make(chan struct{}),
		description:           description,
	}
}

// startCleanupTask starts the idle-cleanup goroutine, unless the pool has been
// closed or cleanup is disabled (maxIdleTime <= 0). The goroutine is tracked
// by cleanupWG so Close can wait for it to exit.
func (p *connectionPool) startCleanupTask(maxIdleTime time.Duration) {
	if maxIdleTime <= 0 {
		return
	}
	p.Lock()
	if p.closed {
		p.Unlock()
		return
	}
	p.cleanupWG.Add(1)
	p.Unlock()

	go func() {
		defer p.cleanupWG.Done()
		p.checkAndCleanIdleConnections(maxIdleTime)
	}()
}

func poolKey(logicalAddr *url.URL, physicalAddr *url.URL, keySuffix int32) string {
	return fmt.Sprint(logicalAddr.Host, "-", physicalAddr.Host, "-", keySuffix)
}

// GetConnection get a connection from ConnectionPool.
func (p *connectionPool) GetConnection(logicalAddr *url.URL, physicalAddr *url.URL,
	keySuffix int32) (Connection, error) {
	if logicalAddr == nil || physicalAddr == nil {
		return nil, errors.New("logical and physical addresses are required")
	}

	candidates := p.candidateAddresses(physicalAddr)
	return p.getConnection(logicalAddr, physicalAddr, candidates, keySuffix)
}

// candidateAddresses returns the ordered candidate physical addresses for a
// GetConnection call. When the pool was configured with the ServiceURL host
// list and the requested address belongs to it, the candidates walk the whole
// list starting at the requested host and then continue in ServiceHosts order
// (wrapping around once) so the switch tries "the next host" before any other.
// Otherwise only the requested physical address is used, preserving the
// single-host / post-lookup / proxied behavior.
func (p *connectionPool) candidateAddresses(physicalAddr *url.URL) []*url.URL {
	p.Lock()
	hosts := p.serviceHosts
	p.Unlock()

	if len(hosts) == 0 {
		return []*url.URL{physicalAddr}
	}

	start := -1
	for i, host := range hosts {
		if addressesEqual(host, physicalAddr.Host) {
			start = i
			break
		}
	}
	if start < 0 {
		return []*url.URL{physicalAddr}
	}

	candidates := make([]*url.URL, 0, len(hosts))
	for i := 0; i < len(hosts); i++ {
		candidate := *physicalAddr
		candidate.Host = hosts[(start+i)%len(hosts)]
		candidates = append(candidates, &candidate)
	}
	return candidates
}

// addressesEqual compares two "host:port" strings, tolerating case differences
// in the host name and minor formatting differences in IPv6 literals.
func addressesEqual(a, b string) bool {
	if strings.EqualFold(a, b) {
		return true
	}
	ah, ap, aerr := net.SplitHostPort(a)
	bh, bp, berr := net.SplitHostPort(b)
	if aerr == nil && berr == nil {
		return strings.EqualFold(ah, bh) && ap == bp
	}
	return false
}

func (p *connectionPool) getConnection(logicalAddr *url.URL, keyPhysical *url.URL,
	candidates []*url.URL, keySuffix int32) (Connection, error) {
	p.log.WithField("logicalAddr", logicalAddr).
		WithField("physicalAddr", keyPhysical).
		WithField("candidateCount", len(candidates)).
		WithField("keySuffix", keySuffix).Debug("Getting pooled connection")

	if len(candidates) == 0 {
		return nil, errors.New("no broker hosts to connect to")
	}

	key := poolKey(logicalAddr, keyPhysical, keySuffix)

	var stale *connection
	p.Lock()
	if p.closed {
		p.Unlock()
		return nil, ErrConnectionPoolClosed
	}

	if conn, ok := p.connections[key]; ok {
		p.log.Debugf("Found connection in pool key=%s logical_addr=%+v physical_addr=%+v",
			key, conn.logicalAddr, conn.physicalAddr)

		// When the current connection is in a closed state or the broker
		// actively notifies that the current connection is closed, we need to
		// remove the connection object from the pool and create a new one.
		if !conn.closed() {
			conn.ResetLastActive()
			p.Unlock()
			return conn, nil
		}
		p.log.Debugf("Removed connection from pool key=%s logical_addr=%+v physical_addr=%+v",
			key, conn.logicalAddr, conn.physicalAddr)
		delete(p.connections, key)
		stale = conn
	}

	// Another caller already started the connection round for this key; wait
	// for and share its result instead of dialing every host again.
	if group, ok := p.dials[key]; ok {
		p.Unlock()
		if stale != nil {
			stale.Close()
		}
		<-group.readyCh
		return group.conn, group.err
	}

	group := newDialGroup()
	p.dials[key] = group
	p.Unlock()

	// Close the stale connection outside the pool lock: its listeners may call
	// back into the pool when they are notified.
	if stale != nil {
		stale.Close()
	}

	conn, dialErr := p.dialWithFailover(logicalAddr, keyPhysical, candidates, group)

	p.Lock()
	if dialErr == nil && conn != nil && !p.closed {
		// The winning connection is the only entry published for the key;
		// failed candidate connections were never inserted into the pool.
		p.connections[key] = conn
		group.finish(conn, nil)
		delete(p.dials, key)
		p.Unlock()
		return conn, nil
	}

	err := dialErr
	if err == nil {
		// The round succeeded but the pool was closed in the meantime.
		err = ErrConnectionPoolClosed
	}
	group.finish(nil, err)
	delete(p.dials, key)
	p.Unlock()

	// Closing outside the pool lock keeps listener callbacks that may re-enter
	// the pool from running while the lock is held. conn.Close is idempotent.
	if conn != nil {
		conn.Close()
	}
	return nil, err
}

// beginAttempt publishes the candidate connection currently being established
// so a concurrent Close can interrupt it. It returns false when the pool has
// already been closed.
func (p *connectionPool) beginAttempt(group *dialGroup, conn *connection) bool {
	p.Lock()
	defer p.Unlock()
	if p.closed {
		return false
	}
	group.current = conn
	return true
}

// endAttempt clears the in-flight marker once the attempt has settled.
func (p *connectionPool) endAttempt(group *dialGroup, conn *connection) {
	p.Lock()
	if group.current == conn {
		group.current = nil
	}
	p.Unlock()
}

func (p *connectionPool) isClosed() bool {
	p.Lock()
	defer p.Unlock()
	return p.closed
}

// dialWithFailover tries the candidates in order. Each failed host's
// connection is closed and never published; the first ready connection is
// returned. The closed flag is checked before every host so a Close during a
// longer multi-host window stops further attempts.
func (p *connectionPool) dialWithFailover(logicalAddr *url.URL, keyPhysical *url.URL,
	candidates []*url.URL, group *dialGroup) (*connection, error) {
	attempts := make([]HostAttemptError, 0, len(candidates))

	for _, physicalAddr := range candidates {
		if p.isClosed() {
			return nil, ErrConnectionPoolClosed
		}

		// A direct connection (logical == requested physical) that switches to
		// another host must not be treated as proxy traffic; otherwise the
		// handshake would ask the new broker to proxy back to the failed host.
		// Proxied connections keep their logical broker address.
		logicalForConn := logicalAddr
		if addressesEqual(logicalAddr.Host, keyPhysical.Host) {
			logicalForConn = physicalAddr
		}

		conn := newConnection(connectionOptions{
			logicalAddr:       logicalForConn,
			physicalAddr:      physicalAddr,
			tls:               p.tlsOptions,
			connectionTimeout: p.connectionTimeout,
			auth:              p.auth,
			keepAliveInterval: p.keepAliveInterval,
			logger:            p.log,
			metrics:           p.metrics,
			description:       p.description,
		})

		if !p.beginAttempt(group, conn) {
			conn.Close()
			return nil, ErrConnectionPoolClosed
		}
		conn.start()
		readyErr := conn.waitUntilReady()
		p.endAttempt(group, conn)

		if readyErr == nil {
			if p.isClosed() {
				conn.Close()
				return nil, ErrConnectionPoolClosed
			}
			return conn, nil
		}

		cause := conn.EstablishError()
		if cause == nil {
			cause = readyErr
		}
		attempts = append(attempts, HostAttemptError{
			Host: physicalAddr.Host,
			Err:  cause,
		})

		p.log.WithError(cause).
			WithField("physicalAddr", physicalAddr).
			Warnf("Broker host %s failed during connection establishment; trying next configured host",
				physicalAddr.Host)

		// The connection's own goroutine already closes it on failure; Close is
		// idempotent. It must not remain referenced by the pool.
		conn.Close()

		if p.isClosed() {
			return nil, ErrConnectionPoolClosed
		}
	}

	return nil, &AllHostsUnreachableError{
		LogicalAddr: logicalAddr.Host,
		Attempts:    attempts,
	}
}

func (p *connectionPool) GetConnections() map[string]Connection {
	p.Lock()
	conns := make(map[string]Connection)
	for k, c := range p.connections {
		conns[k] = c
	}
	p.Unlock()
	return conns
}

func (p *connectionPool) GenerateRoundRobinIndex() int32 {
	return int32(atomic.AddUint32(&p.roundRobinCnt, 1) % p.maxConnectionsPerHost)
}

// Close shuts the pool down. It is idempotent: repeated or concurrent calls
// return without panicking. After the first Close, GetConnection is rejected,
// no new connections are created, no new cleanup goroutine is started, all
// pooled and in-flight candidate connections are closed, and the idle-cleanup
// goroutine has exited before Close returns.
func (p *connectionPool) Close() {
	p.Lock()
	if p.closed {
		p.Unlock()
		// Wait for the first Close (possibly running on another goroutine) to
		// finish tearing the pool down.
		p.cleanupWG.Wait()
		return
	}
	p.closed = true
	close(p.closeCh)

	conns := make([]*connection, 0, len(p.connections))
	for k, c := range p.connections {
		delete(p.connections, k)
		conns = append(conns, c)
	}

	// Close any candidate connection currently inside a connection round so a
	// blocked dial/handshake is interrupted and waiting callers wake up.
	active := make([]*connection, 0)
	for _, group := range p.dials {
		if group.current != nil {
			active = append(active, group.current)
			group.current = nil
		}
	}
	p.Unlock()

	// Close outside the pool lock: listeners and handlers are notified and may
	// call back into the pool.
	for _, c := range conns {
		c.Close()
	}
	for _, c := range active {
		c.Close()
	}

	p.cleanupWG.Wait()
}

func (p *connectionPool) checkAndCleanIdleConnections(maxIdleTime time.Duration) {
	if maxIdleTime <= 0 {
		return
	}
	ticker := time.NewTicker(maxIdleTime)
	defer ticker.Stop()

	for {
		select {
		case <-p.closeCh:
			return
		case <-ticker.C:
			p.cleanIdleConnections(maxIdleTime)
		}
	}
}

// cleanIdleConnections removes and closes connections that have been idle for
// longer than maxIdleTime. The idle decision and the map removal happen under
// the pool lock, so a GetConnection racing the scan either observes the
// connection (refreshing its last-active time under the same lock) or finds it
// already removed and creates a new one. Connections are closed outside the
// lock, and each connection is only closed by the one scan that removed it
// (connection.Close is also idempotent).
func (p *connectionPool) cleanIdleConnections(maxIdleTime time.Duration) {
	p.Lock()
	if p.closed {
		p.Unlock()
		return
	}
	expired := make([]*connection, 0)
	for k, c := range p.connections {
		if c.CheckIdle(maxIdleTime) {
			p.log.Debugf("Closed connection from pool due to inactivity. logical_addr=%+v physical_addr=%+v",
				c.logicalAddr, c.physicalAddr)
			delete(p.connections, k)
			expired = append(expired, c)
		}
	}
	p.Unlock()

	for _, c := range expired {
		c.Close()
	}
}
