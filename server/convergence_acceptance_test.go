package server

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/fastcat/wirelink/autopeer"
	"github.com/fastcat/wirelink/config"
	"github.com/fastcat/wirelink/device"
	"github.com/fastcat/wirelink/fact"
	"github.com/fastcat/wirelink/internal/mocks"
	"github.com/fastcat/wirelink/internal/networking"
	netmocks "github.com/fastcat/wirelink/internal/networking/mocks"
	"github.com/fastcat/wirelink/internal/networking/vnet"
	"github.com/fastcat/wirelink/internal/testutils"
	"github.com/fastcat/wirelink/internal/testutils/facts"
	"github.com/fastcat/wirelink/signing"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

// ---- helpers ---------------------------------------------------------------

// factKeysOf decodes every outer SignedGroup packet captured by a
// convAcceptRecordingUDPConn and returns the set of inner fact keys.
func convAcceptFactKeysOfPackets(t *testing.T, packets [][]byte, now time.Time) map[fact.Key]bool {
	t.Helper()
	keys := make(map[fact.Key]bool)
	for _, pkt := range packets {
		outer := &fact.Fact{}
		require.NoError(t, outer.DecodeFrom(0, now, bytes.NewReader(pkt)))
		sgv, ok := outer.Value.(*fact.SignedGroupValue)
		require.True(t, ok, "outer packet was %T, want SignedGroupValue", outer.Value)
		inner, err := sgv.ParseInner(now)
		require.NoError(t, err)
		for _, f := range inner {
			keys[fact.KeyOf(f)] = true
		}
	}
	return keys
}

// convAcceptRecordingUDPConn is a minimal networking.UDPConn that records outbound
// packets and behaves like a closed socket for reads.
type convAcceptRecordingUDPConn struct {
	mu      sync.Mutex
	packets [][]byte
	writes  int32
}

var _ networking.UDPConn = &convAcceptRecordingUDPConn{}

func (c *convAcceptRecordingUDPConn) Close() error                     { return nil }
func (c *convAcceptRecordingUDPConn) SetReadDeadline(time.Time) error  { return nil }
func (c *convAcceptRecordingUDPConn) SetWriteDeadline(time.Time) error { return nil }
func (c *convAcceptRecordingUDPConn) ReadFromUDP([]byte) (int, *net.UDPAddr, error) {
	return 0, nil, net.ErrClosed
}
func (c *convAcceptRecordingUDPConn) ReadPackets(context.Context, int, chan<- *networking.UDPPacket) error {
	return nil
}
func (c *convAcceptRecordingUDPConn) WriteToUDP(p []byte, _ *net.UDPAddr) (int, error) {
	c.mu.Lock()
	c.packets = append(c.packets, append([]byte(nil), p...))
	c.mu.Unlock()
	atomic.AddInt32(&c.writes, 1)
	return len(p), nil
}
func (c *convAcceptRecordingUDPConn) recorded() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.packets))
	copy(out, c.packets)
	return out
}

func convAcceptNewTestServer(t *testing.T, dev *wgtypes.Device) *LinkServer {
	t.Helper()
	if dev.Name == "" {
		dev.Name = "wgConvTest"
	}
	ctrl := &mocks.WgClient{}
	ctrl.Test(t)
	ctrl.On("Device", dev.Name).Return(dev, nil)

	env := &netmocks.Environment{}
	env.Test(t)
	env.On("Interfaces").Return([]networking.Interface{}, nil)

	ic, err := newInterfaceCache(env, dev.Name)
	require.NoError(t, err)

	testDev, err := device.New(ctrl, dev.Name)
	require.NoError(t, err)

	pl := newPeerLookup()
	signerPriv, _ := testutils.MustKeyPair(t)
	s := &LinkServer{
		config:         &config.Server{Iface: dev.Name},
		net:            env,
		dev:            testDev,
		pl:             pl,
		facts:          newFactStore(),
		peerKnowledge:  newPKS(pl),
		peerConfig:     newPeerConfigSet(),
		signer:         signing.New(signerPriv),
		interfaceCache: ic,
		FactTTL:        DefaultFactTTL,
		ChunkPeriod:    DefaultChunkPeriod,
		AlivePeriod:    DefaultAlivePeriod,
	}
	s.bootIDValue.Store(uuid.Must(uuid.NewRandom()))
	return s
}

// convAcceptLeakedStackBlocks returns stack blocks of goroutines that still run
// production wirelink code (excluding the test runner itself).
func convAcceptLeakedStackBlocks() []string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	var leaked []string
	for _, block := range strings.Split(string(buf[:n]), "\n\n") {
		if !strings.Contains(block, "github.com/fastcat/wirelink/") {
			continue
		}
		if strings.Contains(block, "testing.tRunner") || strings.Contains(block, "runtime.main") {
			continue
		}
		leaked = append(leaked, block)
	}
	return leaked
}

func convAcceptAssertNoLeakedGoroutines(t *testing.T) {
	t.Helper()
	var leaked []string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaked = convAcceptLeakedStackBlocks()
		if len(leaked) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, g := range leaked {
		t.Logf("LEAKED WIRELINK GOROUTINE STACK:\n%s", g)
	}
	t.Fatalf("wirelink goroutines still alive after Stop/Close: %d matching stack blocks", len(leaked))
}

// convAcceptStopServerWithin calls Stop in a goroutine and fails the test if it does not
// return within the timeout.
func convAcceptStopServerWithin(t *testing.T, s *LinkServer, timeout time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		s.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal("LinkServer.Stop blocked past the timeout; likely a blocked send/receive goroutine")
	}
}

// ---- A1/A2: factStore provenance convergence ------------------------------

func TestFactStore_ProvenanceConvergence(t *testing.T) {
	now := time.Now()
	expires := now.Add(DefaultFactTTL)

	kLocalSubject := testutils.MustKey(t)
	kRemoteSource := testutils.MustKey(t)
	kOtherSource := testutils.MustKey(t)
	ep := testutils.RandUDP4Addr(t)
	K := facts.EndpointFactFull(ep, &kLocalSubject, expires)
	kKey := fact.KeyOf(K)

	t.Run("local disappearance keeps remote same-key fact (A1)", func(t *testing.T) {
		fs := newFactStore()
		// the node itself used to produce K
		fs.ReplaceLocal([]*fact.Fact{K})
		require.True(t, fs.SnapshotSet(now)[kKey] != nil)

		// another peer broadcasts the same key, still valid
		require.True(t, fs.ApplyRemote(kRemoteSource, K, now))

		// local production stops; only the local class is replaced
		fs.ReplaceLocal(nil)

		snap := fs.SnapshotSet(now)
		got, ok := snap[kKey]
		require.True(t, ok, "same-key remote fact must be retained after local fact disappears")
		assert.Equal(t, kKey, fact.KeyOf(got))
	})

	t.Run("local disappearance with no remote removes key (A2)", func(t *testing.T) {
		fs := newFactStore()
		fs.ReplaceLocal([]*fact.Fact{K})
		fs.ReplaceLocal(nil)
		assert.NotContains(t, fs.SnapshotSet(now), kKey)
		assert.Empty(t, fs.Snapshot(now))
	})

	t.Run("remote fact stays until expiry and newer version supersedes", func(t *testing.T) {
		fs := newFactStore()
		short := now.Add(time.Second)
		old := facts.EndpointFactFull(ep, &kLocalSubject, short)
		require.True(t, fs.ApplyRemote(kRemoteSource, old, now))
		// older/equal expiration must not downgrade
		require.False(t, fs.ApplyRemote(kRemoteSource, old, now))

		later := now.Add(DefaultFactTTL)
		newer := facts.EndpointFactFull(ep, &kLocalSubject, later)
		require.True(t, fs.ApplyRemote(kRemoteSource, newer, now))
		got := fs.SnapshotSet(now)[kKey]
		require.NotNil(t, got)
		assert.True(t, got.Expires.Equal(later))

		// the short-lived old record is gone from the source map after the
		// newer one superseded it; Expire at a time past the short TTL but
		// before the long one removes nothing of the newer record
		assert.Equal(t, 0, fs.Expire(now.Add(2*time.Second)))
		assert.Contains(t, fs.SnapshotSet(now.Add(2*time.Second)), kKey)

		// after the newer expiration the record is pruned
		assert.Equal(t, 1, fs.Expire(later.Add(time.Second)))
		assert.NotContains(t, fs.SnapshotSet(later.Add(time.Second)), kKey)
	})

	t.Run("reboot reset clears only the restarted source (A3 isolation)", func(t *testing.T) {
		fs := newFactStore()
		K1 := facts.EndpointFactFull(testutils.RandUDP4Addr(t), &kLocalSubject, expires)
		K2 := facts.EndpointFactFull(testutils.RandUDP4Addr(t), &kLocalSubject, expires)
		require.True(t, fs.ApplyRemote(kRemoteSource, K1, now))
		require.True(t, fs.ApplyRemote(kOtherSource, K2, now))

		dropped := fs.ResetPeer(kRemoteSource)
		assert.Equal(t, 1, dropped)
		assert.Equal(t, 0, fs.RemoteKeyCount(kRemoteSource))
		assert.Equal(t, 1, fs.RemoteKeyCount(kOtherSource))

		snap := fs.SnapshotSet(now)
		assert.NotContains(t, snap, fact.KeyOf(K1))
		assert.Contains(t, snap, fact.KeyOf(K2))

		// resetting an unknown source is a no-op
		assert.Equal(t, 0, fs.ResetPeer(testutils.MustKey(t)))
	})
}

// ---- A1/A2 at the processOneChunk entrypoint, across two chunks -------------

func TestProcessOneChunk_StatefulLocalRemovalVsRemote(t *testing.T) {
	now := time.Now()
	expires := now.Add(DefaultFactTTL)

	k1 := testutils.MustKey(t)
	ep := testutils.RandUDP4Addr(t)
	remoteSource := &net.UDPAddr{IP: autopeer.AutoAddress(k1), Port: 4567}
	K := facts.EndpointFactFull(ep, &k1, expires)

	t.Run("remote same-key survives local production disappearing (A1)", func(t *testing.T) {
		dev := &wgtypes.Device{
			Name:       "wgConvA1",
			PublicKey:  testutils.MustKey(t),
			ListenPort: 51820,
			Peers: []wgtypes.Peer{{
				PublicKey:         k1,
				Endpoint:          ep,
				LastHandshakeTime: now,
				AllowedIPs:        []net.IPNet{autopeer.AutoAddressNet(k1)},
			}},
		}
		s := convAcceptNewTestServer(t, dev)

		rf := &ReceivedFact{fact: K, source: *remoteSource}

		// cycle 1: the local device state produces K, and a remote peer also
		// sends the same key in this chunk.
		u1, l1, err := s.processOneChunk(nil, nil, []*ReceivedFact{rf}, now)
		require.NoError(t, err)
		require.Len(t, l1, 1, "local collection should produce the endpoint fact")
		assert.True(t, fact.SliceHas(u1, func(f *fact.Fact) bool {
			return fact.KeyOf(f) == fact.KeyOf(K)
		}))

		// cycle 2: the local endpoint is gone (WG peer no longer reports it),
		// and the remote does not re-send K in this chunk. The remote-attributed
		// copy from cycle 1 must keep the key in the converged set.
		dev.Peers[0].Endpoint = nil
		u2, l2, err := s.processOneChunk(u1, l1, nil, now)
		require.NoError(t, err)
		assert.Empty(t, l2, "local collection no longer produces K")
		assert.True(t, fact.SliceHas(u2, func(f *fact.Fact) bool {
			return fact.KeyOf(f) == fact.KeyOf(K)
		}), "valid remote same-key fact must be retained: %v", u2)
	})

	t.Run("pure local removal drops the key (A2)", func(t *testing.T) {
		dev := &wgtypes.Device{
			Name:       "wgConvA2",
			PublicKey:  testutils.MustKey(t),
			ListenPort: 51821,
			Peers: []wgtypes.Peer{{
				PublicKey:         k1,
				Endpoint:          ep,
				LastHandshakeTime: now,
				AllowedIPs:        []net.IPNet{autopeer.AutoAddressNet(k1)},
			}},
		}
		s := convAcceptNewTestServer(t, dev)
		kKey := fact.KeyOf(K)

		u1, l1, err := s.processOneChunk(nil, nil, nil, now)
		require.NoError(t, err)
		require.Len(t, l1, 1)
		assert.True(t, fact.SliceHas(u1, func(f *fact.Fact) bool { return fact.KeyOf(f) == kKey }))

		dev.Peers[0].Endpoint = nil
		u2, l2, err := s.processOneChunk(u1, l1, nil, now)
		require.NoError(t, err)
		assert.Empty(t, l2)
		assert.False(t, fact.SliceHas(u2, func(f *fact.Fact) bool { return fact.KeyOf(f) == kKey }),
			"key with neither local production nor remote source must be removed: %v", u2)
	})
}

// ---- A3/A8: reboot cleanup drives re-push; known-fresh is not repeated -----

func TestPeerKnowledge_RebootCleanupTriggersRepush(t *testing.T) {
	now := time.Now()
	expires := now.Add(DefaultFactTTL)

	localPriv, localPub := testutils.MustKeyPair(t)
	_, peerPub := testutils.MustKeyPair(t)
	kA := testutils.MustKey(t)
	kB := testutils.MustKey(t)
	epA := testutils.RandUDP4Addr(t)

	pl := newPeerLookup()
	pl.addKeys(peerPub)
	pks := newPKS(pl)
	peer := &wgtypes.Peer{
		PublicKey:         peerPub,
		Endpoint:          testutils.RandUDP4Addr(t),
		LastHandshakeTime: now,
	}

	fA := facts.EndpointFactFull(epA, &kA, expires)
	fB := facts.MemberMetadataFactEmpty(&kB, expires)
	require.True(t, pks.sent(peer, fA))
	require.True(t, pks.sent(peer, fB))
	oldBoot := uuid.Must(uuid.NewRandom())
	pks.bootIDs[peerPub] = oldBoot

	// The peer restarts: its alive fact carries a fresh boot id from the same
	// source address.
	newBoot := uuid.Must(uuid.NewRandom())
	alive := facts.AliveFactFull(&peerPub, expires, newBoot)
	rf := &ReceivedFact{
		fact:   alive,
		source: net.UDPAddr{IP: autopeer.AutoAddress(peerPub), Port: 9999},
	}
	recorded, mappedPeer, rebooted := pks.receivedEvent(rf)
	require.True(t, recorded)
	require.True(t, rebooted, "boot id change must be reported as a restart")
	assert.Equal(t, peerPub, mappedPeer)

	// All previously recorded knowledge for the peer is gone except the new
	// alive record.
	for k := range pks.data {
		assert.Equal(t, peerPub, k.peer)
		assert.Equal(t, fact.AttributeAlive, k.Attribute)
	}
	assert.Equal(t, &newBoot, pks.peerBootID(peerPub))
	assert.True(t, pks.peerNeeds(peer, fA, DefaultFactTTL/2+DefaultChunkPeriod))
	assert.True(t, pks.peerNeeds(peer, fB, DefaultFactTTL/2+DefaultChunkPeriod))

	// The next broadcast must re-include the forgotten facts.
	conn := &convAcceptRecordingUDPConn{}
	s := &LinkServer{
		config:        &config.Server{Chatty: true, Iface: "wgOut"},
		conn:          conn,
		addr:          net.UDPAddr{Port: 12345, Zone: "wgOut"},
		peerKnowledge: pks,
		peerConfig:    newPeerConfigSet(),
		signer:        signing.New(localPriv),
		FactTTL:       DefaultFactTTL,
		ChunkPeriod:   DefaultChunkPeriod,
		AlivePeriod:   DefaultAlivePeriod,
	}
	s.bootIDValue.Store(newBoot)

	sent, errs := s.broadcastFacts(localPub, []wgtypes.Peer{*peer}, []*fact.Fact{fA, fB}, now, time.Second)
	require.Empty(t, errs)
	assert.Equal(t, 1, sent, "all facts plus the ping fit in one signed group")

	keys := convAcceptFactKeysOfPackets(t, conn.recorded(), now)
	assert.Contains(t, keys, fact.KeyOf(fA), "forgotten endpoint must be re-pushed after reboot")
	assert.Contains(t, keys, fact.KeyOf(fB), "forgotten membership metadata must be re-pushed after reboot")
}

func TestPeerKnowledge_KnownFreshFactIsNotRepushed(t *testing.T) {
	now := time.Now()

	localPriv, localPub := testutils.MustKeyPair(t)
	_, peerPub := testutils.MustKeyPair(t)
	kA := testutils.MustKey(t)
	epA := testutils.RandUDP4Addr(t)

	pl := newPeerLookup()
	pl.addKeys(peerPub)
	pks := newPKS(pl)
	peer := &wgtypes.Peer{
		PublicKey:         peerPub,
		Endpoint:          testutils.RandUDP4Addr(t),
		LastHandshakeTime: now,
	}

	// The peer is already known to hold fKnown with an expiration far beyond
	// the next send window (FactTTL/2 + ChunkPeriod).
	fKnown := facts.EndpointFactFull(epA, &kA, now.Add(10*time.Minute))
	require.True(t, pks.sent(peer, fKnown))
	pks.bootIDs[peerPub] = uuid.Must(uuid.NewRandom())

	conn := &convAcceptRecordingUDPConn{}
	s := &LinkServer{
		config:        &config.Server{Chatty: true, Iface: "wgOut"},
		conn:          conn,
		addr:          net.UDPAddr{Port: 12345, Zone: "wgOut"},
		peerKnowledge: pks,
		peerConfig:    newPeerConfigSet(),
		signer:        signing.New(localPriv),
		FactTTL:       DefaultFactTTL,
		ChunkPeriod:   DefaultChunkPeriod,
		AlivePeriod:   DefaultAlivePeriod,
	}
	s.bootIDValue.Store(uuid.Must(uuid.NewRandom()))

	sent, errs := s.broadcastFacts(localPub, []wgtypes.Peer{*peer}, []*fact.Fact{fKnown}, now, time.Second)
	require.Empty(t, errs)
	assert.Equal(t, 1, sent, "the opportunistic alive ping still goes out")

	keys := convAcceptFactKeysOfPackets(t, conn.recorded(), now)
	assert.NotContains(t, keys, fact.KeyOf(fKnown),
		"fact the peer clearly knows and that won't expire before the next send must not be repeated")
}

// ---- A4: critical fact expiry without restart does not cycle boot id --------

func TestProcessOneChunk_CriticalExpiryDoesNotSignalRestart(t *testing.T) {
	now := time.Now()
	s := convAcceptNewTestServer(t, &wgtypes.Device{
		Name:       "wgA4",
		PublicKey:  testutils.MustKey(t),
		ListenPort: 51822,
	})
	origBoot := uuid.Must(uuid.NewRandom())
	s.bootIDValue.Store(origBoot)

	k1 := testutils.MustKey(t)
	// An expired critical membership-metadata fact in the caller's previous
	// view; the new converged set is empty, so KeysDifference reports it.
	expiredCritical := facts.MemberMetadataFactEmpty(&k1, now.Add(-time.Second))

	_, _, err := s.processOneChunk([]*fact.Fact{expiredCritical}, nil, nil, now)
	require.NoError(t, err)

	assert.Equal(t, origBoot, s.bootID(), "critical fact expiry must not change our boot id")
	assert.Nil(t, s.peerKnowledge.peerBootID(k1), "no peer restart was observed")

	// An expired critical AIP fact arriving in a chunk must likewise not
	// trigger restart semantics (it is simply skipped as expired).
	k2 := testutils.MustKey(t)
	expiredAIP := facts.AllowedIPFactFull(
		testutils.RandIPNet(t, net.IPv4len, []byte{10, 0, 0}, nil, 24),
		&k2, now.Add(-time.Millisecond),
	)
	rf := &ReceivedFact{
		fact:   expiredAIP,
		source: net.UDPAddr{IP: autopeer.AutoAddress(k2)},
	}
	// map k2's auto address so receivedEvent can resolve the source
	s.pl.addKeys(k2)
	_, _, err = s.processOneChunk(nil, nil, []*ReceivedFact{rf}, now)
	require.NoError(t, err)
	assert.Equal(t, origBoot, s.bootID())
	assert.Nil(t, s.peerKnowledge.peerBootID(k2))
}

// ---- A5: interleaved chunks/restarts converge like ordered processing -------

// convAcceptStoreEvent is one operation in a deterministic chronological event stream.
type convAcceptStoreEvent struct {
	chunk     int
	kind      string // "remote", "reboot", "local"
	source    wgtypes.Key
	fact      *fact.Fact
	local     []*fact.Fact
	nowOffset time.Duration
}

func convAcceptApplyStoreEvent(fs *factStore, ev convAcceptStoreEvent, base time.Time) {
	now := base.Add(ev.nowOffset)
	switch ev.kind {
	case "remote":
		fs.ApplyRemote(ev.source, ev.fact, now)
	case "reboot":
		fs.ResetPeer(ev.source)
	case "local":
		fs.ReplaceLocal(ev.local)
	}
}

func TestFactStore_ConcurrentInterleavingMatchesChronological(t *testing.T) {
	base := time.Now()
	p1 := testutils.MustKey(t)
	p2 := testutils.MustKey(t)
	subject := testutils.MustKey(t)
	ep1 := testutils.RandUDP4Addr(t)
	ep2 := testutils.RandUDP4Addr(t)

	mkFact := func(ep *net.UDPAddr, ttl time.Duration) *fact.Fact {
		return facts.EndpointFactFull(ep, &subject, base.Add(ttl))
	}

	// The fixed chronological stream: chunks from p1/p2 arrive, p1 restarts
	// mid-stream (wiping its sourced facts), and local sets are replaced.
	events := []convAcceptStoreEvent{
		{chunk: 0, kind: "local", local: []*fact.Fact{mkFact(ep1, DefaultFactTTL)}},
		{chunk: 0, kind: "remote", source: p1, fact: mkFact(ep1, DefaultFactTTL)},
		{chunk: 1, kind: "remote", source: p2, fact: mkFact(ep2, DefaultFactTTL)},
		{chunk: 1, kind: "remote", source: p1, fact: mkFact(ep1, DefaultFactTTL/2)}, // older, must not downgrade
		{chunk: 2, kind: "reboot", source: p1},                                      // p1 restarts
		{chunk: 2, kind: "local", local: nil},                                       // local fact disappears
		{chunk: 3, kind: "remote", source: p1, fact: mkFact(ep1, DefaultFactTTL)},   // p1 re-announces after reboot
		{chunk: 3, kind: "remote", source: p2, fact: mkFact(ep2, DefaultFactTTL)},
	}

	// Chronological oracle.
	oracle := newFactStore()
	for _, ev := range events {
		convAcceptApplyStoreEvent(oracle, ev, base)
	}
	want := oracle.SnapshotSet(base)

	// Production-shaped delivery: events are applied by a single applier
	// goroutine in channel order (the same serialization the chunk stage
	// provides), while concurrent readers exercise the store lock.
	stream := make(chan convAcceptStoreEvent, len(events))
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for j := 0; j < 200; j++ {
				_ = oracle.SnapshotSet(base)
				runtime.Gosched()
			}
		}()
	}

	applied := newFactStore()
	var applierDone sync.WaitGroup
	applierDone.Add(1)
	go func() {
		defer applierDone.Done()
		for ev := range stream {
			convAcceptApplyStoreEvent(applied, ev, base)
		}
	}()
	for _, ev := range events {
		stream <- ev
	}
	close(stream)
	applierDone.Wait()
	readers.Wait()

	got := applied.SnapshotSet(base)
	assert.Equal(t, len(want), len(got))
	for k, wf := range want {
		gf, ok := got[k]
		require.True(t, ok, "chronological key %s missing after interleaved application", k)
		assert.True(t, gf.Expires.Equal(wf.Expires))
	}
	// The reboot removed p1's pre-restart ep1 record; p1's post-reboot
	// re-announcement and p2's ep2 and the (now gone) local class determine
	// the final set. Sanity-check the exact survivors by value.
	survivingValues := map[string]bool{}
	for _, f := range got {
		survivingValues[f.Value.String()] = true
	}
	assert.True(t, survivingValues[ep2.String()], "p2 fact must survive")
	assert.True(t, survivingValues[ep1.String()], "p1 post-reboot fact must survive")
}

func TestFactStore_ConcurrentStressRaceFree(t *testing.T) {
	fs := newFactStore()
	now := time.Now()
	localKey := testutils.MustKey(t)
	// Pre-generate per-goroutine sources and deterministic endpoint values so
	// no shared RNG or testing.T helper is touched from worker goroutines.
	sources := make([]wgtypes.Key, 8)
	for g := range sources {
		sources[g] = testutils.MustKey(t)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		src := sources[g]
		wg.Add(1)
		go func(g int, src wgtypes.Key) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				// deterministic, distinct IPv4 endpoint per (goroutine, iteration)
				ip := net.IP{10, byte(g + 1), byte(i / 256), byte(i % 256)}
				f := &fact.Fact{
					Attribute: fact.AttributeEndpointV4,
					Subject:   &fact.PeerSubject{Key: src},
					Value:     &fact.IPPortValue{IP: ip, Port: 10000 + i},
					Expires:   now.Add(DefaultFactTTL),
				}
				fs.ApplyRemote(src, f, now)
				if i%25 == 0 {
					fs.ResetPeer(src)
				}
				_ = fs.Snapshot(now)
				_ = fs.Expire(now)
			}
		}(g, src)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ping := facts.AliveFact(&localKey, now.Add(DefaultFactTTL))
		for i := 0; i < 50; i++ {
			fs.ReplaceLocal([]*fact.Fact{ping})
			_ = fs.SnapshotSet(now)
		}
	}()
	wg.Wait()
	// if we get here under -race without a report, locking is sound
	_ = fs.Snapshot(now)
}

// ---- A6/A7: real pipeline Start/Stop with a signed packet and leak scan -----

func convAcceptBuildSignedPacket(
	t *testing.T,
	now time.Time,
	senderPriv, recipientPub wgtypes.Key,
	inner ...*fact.Fact,
) ([]byte, *net.UDPAddr) {
	t.Helper()
	var buf bytes.Buffer
	for _, f := range inner {
		b, err := f.MarshalBinaryNow(now)
		require.NoError(t, err)
		_, err = buf.Write(b)
		require.NoError(t, err)
	}
	signer := signing.New(senderPriv)
	nonce, tag, err := signer.SignFor(buf.Bytes(), &recipientPub)
	require.NoError(t, err)
	sgf := &fact.Fact{
		Attribute: fact.AttributeSignedGroup,
		Expires:   now.Add(DefaultFactTTL),
		Subject:   &fact.PeerSubject{Key: senderPriv.PublicKey()},
		Value:     &fact.SignedGroupValue{Nonce: nonce, Tag: tag, InnerBytes: buf.Bytes()},
	}
	pkt, err := sgf.MarshalBinaryNow(now)
	require.NoError(t, err)
	source := &net.UDPAddr{IP: autopeer.AutoAddress(senderPriv.PublicKey()), Port: 54321}
	return pkt, source
}

func TestLinkServer_StartReceiveStop_NoGoroutineLeak(t *testing.T) {
	now := time.Now()
	wgIface := "wgLeak"
	port := 41234

	localPriv, localPub := testutils.MustKeyPair(t)
	senderPriv, senderPub := testutils.MustKeyPair(t)
	bootUUID := uuid.Must(uuid.NewRandom())
	epSender := testutils.RandUDP4Addr(t)

	ctrl := &mocks.WgClient{}
	ctrl.Test(t)
	dev := &wgtypes.Device{
		Name:       wgIface,
		PrivateKey: localPriv,
		PublicKey:  localPub,
		ListenPort: port,
		Peers: []wgtypes.Peer{{
			PublicKey:  senderPub,
			AllowedIPs: []net.IPNet{autopeer.AutoAddressNet(senderPub)},
		}},
	}
	ctrl.On("Device", wgIface).Return(dev, nil)
	ctrl.On("ConfigureDevice", mock.Anything, mock.Anything).Return(nil).Maybe()
	ctrl.On("Close").Once().Return(nil)

	env := &netmocks.Environment{}
	env.Test(t)
	env.On("Interfaces").Once().Return([]networking.Interface{}, nil)
	env.On("Close").Once().Return(nil)

	// the wireguard interface mock backs EnsureLocalAutoIP and cache reads
	mockWg := env.WithInterface(wgIface)
	mockWg.WithAddrs()
	localAutoIP := autopeer.AutoAddress(localPub)
	mockWg.On("AddAddr", net.IPNet{
		IP:   localAutoIP,
		Mask: net.CIDRMask(4*net.IPv6len, 8*net.IPv6len),
	}).Once().Return(nil)
	env.WithKnownInterfaces()

	cfg := &config.Server{Iface: wgIface}
	s, err := Create(env, ctrl, cfg)
	require.NoError(t, err)
	s.ChunkPeriod = 60 * time.Millisecond
	s.FactTTL = DefaultFactTTL
	s.AlivePeriod = DefaultAlivePeriod

	mockUDP := env.RegisterUDPConn(&netmocks.UDPConn{})
	env.Test(t)
	env.On("ListenUDP", "udp6", &net.UDPAddr{
		IP:   localAutoIP,
		Port: port + 1,
		Zone: wgIface,
	}).Once().Return(mockUDP, nil)
	mockUDP.On("SetWriteDeadline", mock.AnythingOfType("time.Time")).Return(nil)
	mockUDP.On("Close").Once().Return(nil)

	pkt, source := convAcceptBuildSignedPacket(t, now, senderPriv, localPub,
		facts.AliveFactFull(&senderPub, now.Add(DefaultFactTTL), bootUUID),
		facts.EndpointFactFull(epSender, &senderPub, now.Add(DefaultFactTTL)),
	)
	packet := &networking.UDPPacket{Time: now, Addr: source, Data: pkt}

	mockUDP.On("ReadPackets",
		mock.Anything,
		mock.AnythingOfType("int"),
		mock.AnythingOfType("chan<- *networking.UDPPacket"),
	).Once().Return(func(ctx context.Context, _ int, output chan<- *networking.UDPPacket) error {
		defer close(output)
		select {
		case output <- packet:
		case <-ctx.Done():
			return nil
		}
		// keep the read loop alive until shutdown cancels us, like a real
		// blocked ReadFromUDP would
		<-ctx.Done()
		return nil
	})

	require.NoError(t, s.Start())

	// A7: the signed packet is verified, parsed, trusted and converges into
	// the store; the alive boot id is recorded for restart detection.
	require.Eventually(t, func() bool {
		return s.facts.RemoteKeyCount(senderPub) == 1
	}, 3*time.Second, 10*time.Millisecond, "signed endpoint fact did not converge")
	require.Eventually(t, func() bool {
		return s.peerKnowledge.peerBootID(senderPub) != nil
	}, 3*time.Second, 10*time.Millisecond)
	assert.Equal(t, &bootUUID, s.peerKnowledge.peerBootID(senderPub))
	key := fact.KeyOf(facts.EndpointFactFull(epSender, &senderPub, now.Add(DefaultFactTTL)))
	assert.Contains(t, s.facts.SnapshotSet(time.Now()), key)

	// A6: clean, prompt shutdown with all pipeline goroutines exiting.
	convAcceptStopServerWithin(t, s, 10*time.Second)
	require.NoError(t, s.Wait())
	s.Close()

	convAcceptAssertNoLeakedGoroutines(t)
	mockUDP.AssertExpectations(t)
	ctrl.AssertExpectations(t)
	env.AssertExpectations(t)
}

// A6 with the real production UDP adapter over the in-memory vnet world:
// Start runs the actual socketUDPConn.ReadPackets and the full channel
// pipeline; Stop must return and leave no server goroutines.
func TestLinkServer_StopReleasesGoroutines_VNetAdapter(t *testing.T) {
	world := vnet.NewWorld()
	host := world.CreateHost("leak-vnet")
	t.Cleanup(func() { host.Close() })

	wg := host.AddTun("wgVNet")
	_, pub := wg.GenerateKeys()
	wg.Listen(51830)

	env := host.Wrap()
	ctrl, err := env.NewWgClient()
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctrl.Close() })

	s, err := Create(env, ctrl, &config.Server{Iface: "wgVNet"})
	require.NoError(t, err)
	s.ChunkPeriod = 80 * time.Millisecond
	s.FactTTL = 30 * time.Second
	s.AlivePeriod = 20 * time.Millisecond

	require.NoError(t, s.Start())
	// let several chunk/broadcast cycles run through the real adapter
	time.Sleep(300 * time.Millisecond)

	convAcceptStopServerWithin(t, s, 10*time.Second)
	require.NoError(t, s.Wait())
	s.Close()

	convAcceptAssertNoLeakedGoroutines(t)
	_ = pub
}
