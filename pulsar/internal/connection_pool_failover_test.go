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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A1: with a multi-host list whose first host refuses connections and a later
// host runs a working Pulsar handshake server, GetConnection fails over in
// order and returns the ready connection to the reachable host.
func TestConnectionPoolMultiHostFirstUnreachableThenReachable(t *testing.T) {
	good := startFakePulsarBroker(t, fakeBrokerHandshake)
	badAddr := freeTCPAddr(t)
	hosts := []string{badAddr, good.addr}

	pool := newTestConnectionPool(t, hosts,
		withPoolTimeouts(2*time.Second, 5*time.Second))

	logical := mustParsePoolURL(t, badAddr)
	cnx, err := pool.GetConnection(logical, mustParsePoolURL(t, badAddr), 0)
	require.NoError(t, err)
	require.NotNil(t, cnx)
	defer cnx.Close()

	conn := cnx.(*connection)
	assert.True(t, conn.getState() == connectionReady,
		"connection must be ready after a successful handshake")
	assert.Equal(t, good.addr, conn.physicalAddr.Host,
		"the pooled connection must land on the reachable later host")

	// The reachable broker saw exactly one handshake-capable attempt.
	require.Eventually(t, func() bool {
		return good.handshakes.Load() == 1
	}, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), good.accepts.Load())

	// The pool exposes exactly the winning connection under the logical key.
	all := pool.GetConnections()
	require.Len(t, all, 1)
	for key, c := range all {
		assert.Equal(t, fmt.Sprintf("%s-%s-0", badAddr, badAddr), key)
		assert.Equal(t, good.addr, c.(*connection).physicalAddr.Host)
	}

	// A second call with the same logical key reuses the pooled connection and
	// must not trigger another failover round.
	cnx2, err := pool.GetConnection(logical, mustParsePoolURL(t, badAddr), 0)
	require.NoError(t, err)
	assert.Same(t, cnx, cnx2)
	assert.Equal(t, int32(1), good.accepts.Load(), "cached connection must be reused")
}

// A2: when every host is unreachable (refused and handshake failure), the
// returned error is a distinguishable aggregate (errors.Is sentinel + typed
// error with per-host attempts), and no failed-host connection remains in the
// pool.
func TestConnectionPoolAllHostsUnreachableDistinctErrorAndNoResidue(t *testing.T) {
	refusedAddr := freeTCPAddr(t)
	handshakeBad := startFakePulsarBroker(t, fakeBrokerAcceptClose)
	// A silent broker drives the handshake-read deadline (keepAlive below).
	silentBad := startFakePulsarBroker(t, fakeBrokerSilent)

	hosts := []string{refusedAddr, handshakeBad.addr, silentBad.addr}
	pool := newTestConnectionPool(t, hosts,
		withPoolTimeouts(500*time.Millisecond, 150*time.Millisecond))

	_, err := pool.GetConnection(mustParsePoolURL(t, refusedAddr),
		mustParsePoolURL(t, refusedAddr), 0)
	require.Error(t, err)

	// Distinguishable from configuration errors and from a plain timeout.
	assert.True(t, errors.Is(err, ErrAllHostsUnreachable),
		"error must wrap the ErrAllHostsUnreachable sentinel, got %v", err)

	var exhausted *AllHostsUnreachableError
	require.ErrorAs(t, err, &exhausted)
	require.Len(t, exhausted.Attempts, len(hosts))
	assert.Equal(t, refusedAddr, exhausted.Attempts[0].Host)
	assert.Equal(t, handshakeBad.addr, exhausted.Attempts[1].Host)
	assert.Equal(t, silentBad.addr, exhausted.Attempts[2].Host)
	for _, attempt := range exhausted.Attempts {
		assert.Error(t, attempt.Err)
	}
	// The aggregate must not be a pulsar.InvalidConfiguration-style error:
	// the internal pool error type is entirely different and unwraps to the
	// per-host dial/handshake causes.
	assert.NotContains(t, err.Error(), "InvalidConfiguration")

	// No failed host connection is left in the pool or in-flight map.
	assert.Empty(t, pool.GetConnections())
	pool.Lock()
	assert.Empty(t, pool.connections)
	assert.Empty(t, pool.dials)
	pool.Unlock()

	// Every host was tried exactly once in the single round.
	assert.Equal(t, int32(1), handshakeBad.accepts.Load())
	assert.Equal(t, int32(1), silentBad.accepts.Load())
}

// A3: N concurrent GetConnection calls for the same logical address share one
// failover round: the failing first host and the reachable second host are
// each dialed exactly once regardless of the caller count.
func TestConnectionPoolConcurrentGetConnectionSharesOneFailoverRound(t *testing.T) {
	const callers = 32

	bad := startFakePulsarBroker(t, fakeBrokerAcceptClose)
	good := startFakePulsarBroker(t, fakeBrokerHandshake)
	hosts := []string{bad.addr, good.addr}

	pool := newTestConnectionPool(t, hosts,
		withPoolTimeouts(2*time.Second, 5*time.Second))

	logical := mustParsePoolURL(t, bad.addr)
	physical := mustParsePoolURL(t, bad.addr)

	start := make(chan struct{})
	var wg sync.WaitGroup
	type callResult struct {
		cnx Connection
		err error
	}
	results := make(chan callResult, callers)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			cnx, err := pool.GetConnection(logical, physical, 0)
			results <- callResult{cnx: cnx, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var winner *connection
	count := 0
	for res := range results {
		require.NoError(t, res.err, "every concurrent caller must share the successful round")
		require.NotNil(t, res.cnx)
		conn := res.cnx.(*connection)
		if winner == nil {
			winner = conn
		} else {
			assert.True(t, conn == winner, "all callers must receive the shared connection")
		}
		count++
	}
	require.Equal(t, callers, count)

	// One switch round only: each host received exactly one TCP attempt.
	require.Eventually(t, func() bool { return bad.accepts.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(1), bad.accepts.Load(),
		"failing host attempts must not scale with concurrent callers")
	assert.Equal(t, int32(1), good.accepts.Load(),
		"reachable host must be dialed once by the shared round")
	require.Eventually(t, func() bool { return good.handshakes.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	// All callers resolved to the connection on the reachable host.
	assert.Equal(t, good.addr, winner.physicalAddr.Host)
}

// A4/A6: Close is idempotent, closes the pool to new GetConnection calls, and
// the idle-cleanup goroutine has exited by the time Close returns. A cleanup
// hammer running concurrently with Close must not panic or leak goroutines.
func TestConnectionPoolCloseIdempotentAndCleanupGoroutineExits(t *testing.T) {
	good := startFakePulsarBroker(t, fakeBrokerHandshake)
	pool := newTestConnectionPool(t, []string{good.addr},
		withPoolIdleTime(15*time.Millisecond),
		withPoolTimeouts(2*time.Second, 5*time.Second))

	cnx, err := pool.GetConnection(mustParsePoolURL(t, good.addr),
		mustParsePoolURL(t, good.addr), 0)
	require.NoError(t, err)

	stopCleaner := make(chan struct{})
	var cleanerWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		cleanerWG.Add(1)
		go func() {
			defer cleanerWG.Done()
			for {
				select {
				case <-stopCleaner:
					return
				default:
				}
				// Exercise the scan path directly with an aggressive threshold
				// while Close may run at any instant.
				pool.cleanIdleConnections(time.Millisecond)
			}
		}()
	}

	// Give the automatic 15ms cleaner and the hammer some overlap with the
	// established connection.
	time.Sleep(80 * time.Millisecond)

	require.NotPanics(t, func() {
		pool.Close()
		pool.Close() // idempotent: must not close(closeCh) twice or panic
	})

	// Close waits for the cleanup goroutine through its WaitGroup; a closed
	// pool must not leave the goroutine running behind the caller.
	assertCleanupGoroutineGone(t, time.Second)

	close(stopCleaner)
	cleanerWG.Wait()

	// After Close, new connection attempts are rejected.
	_, err = pool.GetConnection(mustParsePoolURL(t, good.addr),
		mustParsePoolURL(t, good.addr), 0)
	assert.ErrorIs(t, err, ErrConnectionPoolClosed)

	// No new TCP connection reached the broker after shutdown.
	afterClose := good.accepts.Load()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, afterClose, good.accepts.Load())

	// Closing the handed-out connection again is safe because connection.Close
	// is sync.Once-guarded.
	assert.NotPanics(t, func() {
		cnx.Close()
		cnx.Close()
	})
}

// A5: idle cleanup racing GetConnection must keep serving callers and must not
// leave the pool in a broken state under the race detector.
func TestConnectionPoolIdleCleanupConcurrentWithGetConnection(t *testing.T) {
	broker := startFakePulsarBroker(t, fakeBrokerHandshake)
	pool := newTestConnectionPool(t, []string{broker.addr},
		withPoolIdleTime(50*time.Millisecond),
		withPoolTimeouts(2*time.Second, 5*time.Second))

	addrURL := mustParsePoolURL(t, broker.addr)
	const workers = 16
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var errors atomic.Int32
	var calls atomic.Int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				calls.Add(1)
				cnx, err := pool.GetConnection(addrURL, addrURL, 0)
				if err != nil {
					errors.Add(1)
					continue
				}
				// Touch the connection the way a caller would before use.
				_ = cnx.ID()
			}
		}()
	}

	// Aggressive explicit eviction scans racing the getter.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			pool.cleanIdleConnections(time.Millisecond)
		}
	}()

	// Also let the built-in periodic cleaner fire several times.
	time.Sleep(800 * time.Millisecond)
	close(stop)
	wg.Wait()

	assert.Equal(t, int32(0), errors.Load(),
		"GetConnection must keep succeeding while cleanup races it (calls=%d)", calls.Load())
	assert.Greater(t, calls.Load(), int64(100))

	pool.Close()
	assertCleanupGoroutineGone(t, time.Second)
}

// A6: Close while a failover round is blocked on the first host's handshake
// must interrupt the attempt, unblock the caller with ErrConnectionPoolClosed,
// stop the switch before the next host is dialed, and leave no cleanup
// goroutine behind.
func TestConnectionPoolCloseDuringMultiHostSwitchStopsDialing(t *testing.T) {
	silent := startFakePulsarBroker(t, fakeBrokerSilent)
	good := startFakePulsarBroker(t, fakeBrokerHandshake)

	pool := newTestConnectionPool(t, []string{silent.addr, good.addr},
		withPoolTimeouts(time.Second, 3*time.Second))

	errCh := make(chan error, 1)
	go func() {
		_, err := pool.GetConnection(mustParsePoolURL(t, silent.addr),
			mustParsePoolURL(t, silent.addr), 0)
		errCh <- err
	}()

	// The silent host has accepted the connection: the switch is in flight
	// inside the handshake wait.
	require.Eventually(t, func() bool { return silent.accepts.Load() == 1 },
		2*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		pool.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked while a failover dial was in flight")
	}

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, ErrConnectionPoolClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("GetConnection did not unblock after Close")
	}

	assertCleanupGoroutineGone(t, time.Second)

	// The round must have aborted before reaching the second host.
	assert.Equal(t, int32(0), good.accepts.Load(),
		"no further host may be dialed after Close during a switch")
}

// A5 deterministically: a connection evicted by the cleaner and then closed by
// pool shutdown is closed on its socket exactly once even when several cleanup
// scans and explicit Close calls race.
func TestConnectionPoolCleanupAndCloseDoNotDoubleCloseConnection(t *testing.T) {
	pool := NewConnectionPool(
		nil, auth.NewAuthDisabled(), time.Second, 5*time.Second, 1,
		log.DefaultNopLogger(), newPoolTestMetrics(), "double-close-test", time.Hour,
	).(*connectionPool)
	t.Cleanup(func() { pool.Close() })

	serverPipe, clientPipe := net.Pipe()
	defer serverPipe.Close()
	spy := &countingCloseConn{Conn: clientPipe}

	c := newConnection(connectionOptions{
		logicalAddr:       mustParsePoolURL(t, "spy:6650"),
		physicalAddr:      mustParsePoolURL(t, "spy:6650"),
		connectionTimeout: time.Second,
		keepAliveInterval: 5 * time.Second,
		logger:            log.DefaultNopLogger(),
		metrics:           newPoolTestMetrics(),
		auth:              auth.NewAuthDisabled(),
	})
	c.mu.Lock()
	c.cnx = spy
	c.state.Store(int32(connectionReady))
	c.mu.Unlock()

	key := "spy:6650-spy:6650-0"
	pool.Lock()
	pool.connections[key] = c
	pool.Unlock()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pool.cleanIdleConnections(0)
		}()
	}
	// Direct repeated closes are idempotent as well.
	for i := 0; i < 4; i++ {
		c.Close()
	}
	wg.Wait()

	pool.Close()

	assert.Equal(t, int32(1), spy.closes.Load(),
		"underlying socket must be closed exactly once despite racing cleanup/Close")
}

// Baseline: a single-host pool using the legacy constructor keeps the exact
// historical key format and reuses one connection.
func TestConnectionPoolSingleHostBehaviorUnchanged(t *testing.T) {
	broker := startFakePulsarBroker(t, fakeBrokerHandshake)

	pool := NewConnectionPool(
		nil, auth.NewAuthDisabled(), 2*time.Second, 5*time.Second, 1,
		log.DefaultNopLogger(), newPoolTestMetrics(), "single-host-test", time.Hour,
	)
	t.Cleanup(func() { pool.Close() })

	u := mustParsePoolURL(t, broker.addr)
	cnx, err := pool.GetConnection(u, u, 0)
	require.NoError(t, err)
	defer cnx.Close()

	expectedKey := fmt.Sprintf("%s-%s-0", broker.addr, broker.addr)
	conns := pool.GetConnections()
	assert.Contains(t, conns, expectedKey)

	cnx2, err := pool.GetConnection(u, u, 0)
	require.NoError(t, err)
	assert.Same(t, cnx, cnx2)
	assert.Equal(t, int32(1), broker.handshakes.Load())
}

// Baseline TLS: failover through a TLS-enabled pool to a TLS handshake
// server after a refused plain host keeps working.
func TestConnectionPoolMultiHostTLSFailover(t *testing.T) {
	cert := generateTestTLSCertificate(t)
	tlsBroker := startFakePulsarBroker(t, fakeBrokerHandshake, withFakeTLS(cert))
	badAddr := freeTCPAddr(t)

	tlsOpts := &TLSOptions{AllowInsecureConnection: true}
	pool := newTestConnectionPool(t, []string{badAddr, tlsBroker.addr},
		withPoolTLS(tlsOpts),
		withPoolTimeouts(2*time.Second, 5*time.Second))

	cnx, err := pool.GetConnection(mustParsePoolURL(t, badAddr),
		mustParsePoolURL(t, badAddr), 0)
	require.NoError(t, err)
	defer cnx.Close()

	assert.Equal(t, tlsBroker.addr, cnx.(*connection).physicalAddr.Host)
	require.Eventually(t, func() bool { return tlsBroker.handshakes.Load() == 1 },
		2*time.Second, 10*time.Millisecond)
}

// Baseline authentication: the configured token provider's name and data are
// sent on the handshake of the successful host during a multi-host round.
func TestConnectionPoolMultiHostAuthHandshake(t *testing.T) {
	good := startFakePulsarBroker(t, fakeBrokerHandshake)
	bad := startFakePulsarBroker(t, fakeBrokerAcceptClose)
	tokenAuth := auth.NewAuthenticationToken("secret-token-value")
	require.NoError(t, tokenAuth.Init())

	pool := newTestConnectionPool(t, []string{bad.addr, good.addr},
		withPoolAuth(tokenAuth),
		withPoolTimeouts(2*time.Second, 5*time.Second))

	cnx, err := pool.GetConnection(mustParsePoolURL(t, bad.addr),
		mustParsePoolURL(t, bad.addr), 0)
	require.NoError(t, err)
	defer cnx.Close()

	require.Eventually(t, func() bool { return good.connectCmds.Load() == 1 },
		2*time.Second, 10*time.Millisecond)
	names, data := good.authSnapshot()
	require.Len(t, names, 1)
	assert.Equal(t, "token", names[0])
	require.Len(t, data, 1)
	assert.Equal(t, "secret-token-value", string(data[0]))
}

// A8: after a round exhausts every host, the failed attempts are not cached as
// usable connections: the next GetConnection starts a fresh round and still
// tries the hosts instead of reusing the previous failure.
func TestConnectionPoolRetriesAfterAllHostsExhausted(t *testing.T) {
	refused := freeTCPAddr(t)
	pool := newTestConnectionPool(t, []string{refused},
		withPoolTimeouts(200*time.Millisecond, time.Second))

	u := mustParsePoolURL(t, refused)
	for attempt := 0; attempt < 3; attempt++ {
		_, err := pool.GetConnection(u, u, int32(attempt))
		require.Error(t, err)
		require.ErrorIs(t, err, ErrAllHostsUnreachable)
		assert.Empty(t, pool.GetConnections(), "failed host must not be cached")
	}

	// A live broker is dialed once: a ready connection is then reused rather
	// than re-dialed on every subsequent call.
	good := startFakePulsarBroker(t, fakeBrokerHandshake)
	pool2 := newTestConnectionPool(t, []string{good.addr},
		withPoolTimeouts(2*time.Second, 5*time.Second))
	gu := mustParsePoolURL(t, good.addr)
	var first Connection
	for i := 0; i < 3; i++ {
		cnx, err := pool2.GetConnection(gu, gu, 0)
		require.NoError(t, err)
		if first == nil {
			first = cnx
		} else {
			assert.Same(t, first, cnx)
		}
	}
	assert.Equal(t, int32(1), good.accepts.Load(), "a ready connection is reused, not re-dialed")
	assert.Len(t, pool2.GetConnections(), 1)
}

// A3 negative: concurrent callers facing an all-unreachable list also share a
// single failure round, so each failed host is dialed once, not once per caller,
// and every caller observes the same distinguishable error.
func TestConnectionPoolConcurrentCallsShareOneFailedRound(t *testing.T) {
	const callers = 16
	bad := startFakePulsarBroker(t, fakeBrokerAcceptClose)
	refused := freeTCPAddr(t)
	pool := newTestConnectionPool(t, []string{refused, bad.addr},
		withPoolTimeouts(300*time.Millisecond, time.Second))

	logical := mustParsePoolURL(t, refused)
	physical := mustParsePoolURL(t, refused)

	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := pool.GetConnection(logical, physical, 0)
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	seen := 0
	for err := range results {
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrAllHostsUnreachable)
		seen++
	}
	assert.Equal(t, callers, seen)
	assert.Equal(t, int32(1), bad.accepts.Load(),
		"the failed handshake host must be dialed exactly once, not per caller")
	assert.Empty(t, pool.GetConnections(), "no failed connection may remain pooled")
}
