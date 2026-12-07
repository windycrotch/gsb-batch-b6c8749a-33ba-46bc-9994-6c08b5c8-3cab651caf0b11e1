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
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// ---------------------------------------------------------------------------
// Fake Pulsar broker: speaks just enough of the wire protocol to complete the
// initial CONNECT/CONNECTED handshake used by connectionPool.GetConnection.
// ---------------------------------------------------------------------------

type fakeBrokerMode int

const (
	// fakeBrokerHandshake completes the CONNECT/CONNECTED handshake.
	fakeBrokerHandshake fakeBrokerMode = iota
	// fakeBrokerAcceptClose accepts a TCP connection and closes it without
	// replying, reproducing a handshake failure (EOF on the CONNECT read).
	fakeBrokerAcceptClose
	// fakeBrokerSilent accepts but never replies, reproducing a handshake
	// timeout governed by the client keep-alive deadline.
	fakeBrokerSilent
)

type fakePulsarBroker struct {
	t        *testing.T
	listener net.Listener
	addr     string
	tlsCert  *tls.Certificate
	mode     fakeBrokerMode
	delay    time.Duration
	stopCh   chan struct{}

	accepts     atomic.Int32
	handshakes  atomic.Int32
	connectCmds atomic.Int32

	mu        sync.Mutex
	conns     []net.Conn
	authNames []string
	authData  [][]byte

	wg     sync.WaitGroup
	closed atomic.Bool
}

func startFakePulsarBroker(t *testing.T, mode fakeBrokerMode, opts ...func(*fakePulsarBroker)) *fakePulsarBroker {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	b := &fakePulsarBroker{
		t:        t,
		listener: ln,
		addr:     ln.Addr().String(),
		mode:     mode,
		stopCh:   make(chan struct{}),
	}
	for _, opt := range opts {
		opt(b)
	}
	if b.tlsCert != nil {
		tlsLn := tls.NewListener(ln, &tls.Config{
			Certificates: []tls.Certificate{*b.tlsCert},
			MinVersion:   tls.VersionTLS12,
		})
		b.listener = tlsLn
	}

	t.Cleanup(b.close)
	go b.serve()
	return b
}

func withFakeTLS(cert tls.Certificate) func(*fakePulsarBroker) {
	return func(b *fakePulsarBroker) { b.tlsCert = &cert }
}

func withFakeHandshakeDelay(d time.Duration) func(*fakePulsarBroker) {
	return func(b *fakePulsarBroker) { b.delay = d }
}

func (b *fakePulsarBroker) serve() {
	for {
		c, err := b.listener.Accept()
		if err != nil {
			return
		}
		b.accepts.Add(1)

		if b.mode == fakeBrokerAcceptClose {
			_ = c.Close()
			continue
		}

		b.wg.Add(1)
		go b.handleConn(c)
	}
}

func (b *fakePulsarBroker) handleConn(c net.Conn) {
	defer b.wg.Done()
	defer func() { _ = c.Close() }()

	b.mu.Lock()
	b.conns = append(b.conns, c)
	b.mu.Unlock()

	if tc, ok := c.(*tls.Conn); ok {
		if err := tc.Handshake(); err != nil {
			return
		}
	}

	cmdBytes, err := readPulsarFrame(c)
	if err != nil {
		return
	}
	cmd := &pb.BaseCommand{}
	if err := proto.Unmarshal(cmdBytes, cmd); err != nil {
		return
	}
	if cmd.GetType() != pb.BaseCommand_CONNECT || cmd.Connect == nil {
		return
	}
	b.connectCmds.Add(1)
	b.mu.Lock()
	b.authNames = append(b.authNames, cmd.Connect.GetAuthMethodName())
	b.authData = append(b.authData, append([]byte(nil), cmd.Connect.GetAuthData()...))
	b.mu.Unlock()

	if b.mode == fakeBrokerSilent {
		// Hold the connection without replying until closed.
		_, _ = io.Copy(io.Discard, c)
		return
	}

	if b.delay > 0 {
		select {
		case <-time.After(b.delay):
		case <-b.stopCh:
			return
		}
	}

	connected := &pb.CommandConnected{
		ServerVersion:   proto.String("fake-pulsar-broker-test"),
		ProtocolVersion: proto.Int32(PulsarProtocolVersion),
		MaxMessageSize:  proto.Int32(MaxMessageSize),
	}
	reply := &pb.BaseCommand{
		Type:      pb.BaseCommand_CONNECTED.Enum(),
		Connected: connected,
	}
	if err := writePulsarFrame(c, reply); err != nil {
		return
	}
	b.handshakes.Add(1)

	// Drain subsequent frames (PINGs, etc.) until the client closes.
	_, _ = io.Copy(io.Discard, c)
}

func (b *fakePulsarBroker) close() {
	if !b.closed.CompareAndSwap(false, true) {
		return
	}
	close(b.stopCh)
	_ = b.listener.Close()

	b.mu.Lock()
	conns := append([]net.Conn(nil), b.conns...)
	b.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	b.wg.Wait()
}

func (b *fakePulsarBroker) authSnapshot() ([]string, [][]byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := append([]string(nil), b.authNames...)
	data := make([][]byte, len(b.authData))
	for i, d := range b.authData {
		data[i] = append([]byte(nil), d...)
	}
	return names, data
}

// readPulsarFrame reads one Pulsar wire frame and returns the serialized
// BaseCommand bytes (the frame's command-size prefix is consumed).
func readPulsarFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	frameSize := binaryBigEndianUint32(header[:])
	if frameSize < 4 || frameSize > uint32(MaxFrameSize) {
		return nil, fmt.Errorf("invalid frame size %d", frameSize)
	}
	frame := make([]byte, frameSize)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	cmdSize := binaryBigEndianUint32(frame[:4])
	if cmdSize > frameSize-4 {
		return nil, fmt.Errorf("invalid command size %d in frame %d", cmdSize, frameSize)
	}
	return frame[4 : 4+cmdSize], nil
}

func binaryBigEndianUint32(b []byte) uint32 {
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}

func writePulsarFrame(w io.Writer, cmd *pb.BaseCommand) error {
	payload, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	frameSize := uint32(len(payload) + 4)
	header := make([]byte, 8)
	header[0] = byte(frameSize >> 24)
	header[1] = byte(frameSize >> 16)
	header[2] = byte(frameSize >> 8)
	header[3] = byte(frameSize)
	cmdSize := uint32(len(payload))
	header[4] = byte(cmdSize >> 24)
	header[5] = byte(cmdSize >> 16)
	header[6] = byte(cmdSize >> 8)
	header[7] = byte(cmdSize)
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

// freeTCPAddr binds a listener on an ephemeral port and closes it, returning
// an address that refuses TCP connections on localhost (used as the
// unreachable first host).
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

func mustParsePoolURL(t *testing.T, addr string) *url.URL {
	t.Helper()
	u, err := url.Parse("pulsar://" + addr)
	require.NoError(t, err)
	return u
}

func newPoolTestMetrics() *Metrics {
	return &Metrics{
		ConnectionsOpened: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pool_test_connections_opened",
		}),
		ConnectionsClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pool_test_connections_closed",
		}),
		ConnectionsEstablishmentErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pool_test_establishment_errors",
		}),
		ConnectionsHandshakeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pool_test_handshake_errors",
		}),
	}
}

type poolTestConfig struct {
	connectionTimeout time.Duration
	keepAlive         time.Duration
	idleTime          time.Duration
	tls               *TLSOptions
	auth              auth.Provider
}

func defaultPoolTestConfig() poolTestConfig {
	return poolTestConfig{
		connectionTimeout: 3 * time.Second,
		keepAlive:         5 * time.Second,
		idleTime:          time.Hour,
		auth:              auth.NewAuthDisabled(),
	}
}

func withPoolTimeouts(connTimeout, keepAlive time.Duration) func(*poolTestConfig) {
	return func(c *poolTestConfig) {
		c.connectionTimeout = connTimeout
		c.keepAlive = keepAlive
	}
}

func withPoolIdleTime(d time.Duration) func(*poolTestConfig) {
	return func(c *poolTestConfig) { c.idleTime = d }
}

func withPoolTLS(tlsOpts *TLSOptions) func(*poolTestConfig) {
	return func(c *poolTestConfig) { c.tls = tlsOpts }
}

func withPoolAuth(a auth.Provider) func(*poolTestConfig) {
	return func(c *poolTestConfig) { c.auth = a }
}

func newTestConnectionPool(t *testing.T, hosts []string, opts ...func(*poolTestConfig)) *connectionPool {
	t.Helper()
	cfg := defaultPoolTestConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	pool := NewConnectionPoolWithHosts(
		cfg.tls, cfg.auth, cfg.connectionTimeout, cfg.keepAlive, 1,
		log.DefaultNopLogger(), newPoolTestMetrics(), "connection-pool-test", cfg.idleTime, hosts,
	).(*connectionPool)
	t.Cleanup(func() { pool.Close() })
	return pool
}

// assertCleanupGoroutineGone fails if a checkAndCleanIdleConnections goroutine
// is still present on any runtime stack after the pool was closed.
func assertCleanupGoroutineGone(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		if !bytes.Contains(buf[:n], []byte("checkAndCleanIdleConnections")) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	t.Fatalf("idle cleanup goroutine still present after Close:\n%s", buf[:n])
}

// countingCloseConn wraps a net.Conn and counts Close calls on the socket.
type countingCloseConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countingCloseConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func generateTestTLSCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	return cert
}
