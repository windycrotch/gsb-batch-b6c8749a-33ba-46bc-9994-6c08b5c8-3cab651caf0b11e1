package multiplexer

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jumboframes/armorigo/log"
	"github.com/singchia/geminio"
	"github.com/singchia/geminio/conn"
	"github.com/singchia/geminio/packet"
)

// fakeResetConn is a minimal conn.Conn for dialogueMgr control-write tests.
type fakeResetConn struct {
	mu     sync.Mutex
	window []*packet.WindowUpdatePacket
	resets []*packet.StreamResetPacket
	closed bool
}

func newFakeResetConn() *fakeResetConn {
	return &fakeResetConn{}
}
func (c *fakeResetConn) Read() (packet.Packet, error)      { return nil, errors.New("n/a") }
func (c *fakeResetConn) ChannelRead() <-chan packet.Packet { return nil }
func (c *fakeResetConn) Close()                            {}
func (c *fakeResetConn) ForceClose()                       { c.closed = true }
func (c *fakeResetConn) ClientID() uint64                  { return 1 }
func (c *fakeResetConn) Meta() []byte                      { return nil }
func (c *fakeResetConn) LocalAddr() net.Addr               { return nil }
func (c *fakeResetConn) RemoteAddr() net.Addr              { return nil }
func (c *fakeResetConn) Side() geminio.Side                { return geminio.InitiatorSide }
func (c *fakeResetConn) StreamReset() uint32               { return packet.StreamResetV1 }
func (c *fakeResetConn) Write(p packet.Packet) error       { return c.WriteContext(context.Background(), p) }
func (c *fakeResetConn) WriteContext(ctx context.Context, p packet.Packet) error {
	switch rp := p.(type) {
	case *packet.WindowUpdatePacket:
		c.mu.Lock()
		c.window = append(c.window, rp)
		c.mu.Unlock()
	case *packet.StreamResetPacket:
		c.mu.Lock()
		c.resets = append(c.resets, rp)
		c.mu.Unlock()
	}
	return nil
}
func (c *fakeResetConn) WriteResetContext(ctx context.Context, p *packet.StreamResetPacket) error {
	return c.WriteContext(ctx, p)
}
func (c *fakeResetConn) windows() []*packet.WindowUpdatePacket {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*packet.WindowUpdatePacket, len(c.window))
	copy(out, c.window)
	return out
}

var _ conn.Conn = (*fakeResetConn)(nil)

func newTestMgr(t *testing.T, fc *fakeResetConn) *dialogueMgr {
	t.Helper()
	dm := &dialogueMgr{
		multiplexerOpts:      &multiplexerOpts{opts: &opts{log: log.DefaultLog}},
		cn:                   fc,
		resets:               make(map[uint64]*packet.StreamResetPacket),
		credits:              make(map[*dialogue]*packet.WindowUpdatePacket),
		terminated:           make(map[*dialogue]struct{}),
		creditWake:           make(chan struct{}, 1),
		creditDone:           make(chan struct{}),
		dialogues:            make(map[uint64]*dialogue),
		negotiatingDialogues: make(map[uint64]*dialogue),
		closeCh:              make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	dm.flowCtx, dm.flowCancel = ctx, cancel
	t.Cleanup(cancel)
	go dm.writeCredits()
	return dm
}

// Deterministic interleaving: a credit return is queued, then the dialogue is
// aborted (reset queued, credit entry deleted), then a second return re-adds a
// WindowUpdate for the already-reset dialogue. The update must never reach the
// wire after the reset.
func TestAbortRacesCreditReturnNoUpdateAfterReset(t *testing.T) {
	fc := newFakeResetConn()
	dm := newTestMgr(t, fc)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dg := &dialogue{ctx: ctx}
	const id uint64 = 7
	dm.dialogues[id] = dg

	// First return: a normal update is queued and flushed.
	dm.returnCredit(dg, id, 100, 1)
	waitUntil(t, time.Second, func() bool { return len(fc.windows()) == 1 })

	// Abort queues the reset and purges pending credit.
	if err := dm.queueReset(dg); err != nil {
		t.Fatal(err)
	}
	// A data packet already inside handlePkt completes releaseReceive after the
	// abort and calls returnCredit concurrently.
	dm.returnCredit(dg, id, 200, 1)

	// Let the writer flush the reset and any wrongly queued update.
	time.Sleep(100 * time.Millisecond)

	fc.mu.Lock()
	nWin, nReset := len(fc.window), len(fc.resets)
	fc.mu.Unlock()
	if nReset != 1 {
		t.Fatalf("resets written=%d, want 1", nReset)
	}
	if nWin != 1 {
		t.Fatalf("WindowUpdate written after abort: %d (want only the pre-abort one)", nWin)
	}
}

// A dialogue that closes (ctx canceled) while a credit batch is queued must be
// marked terminated by the writer; later returns from packets still draining
// through handlePkt must not produce further WindowUpdates.
func TestClosedDialogueCreditReturnsAreSuppressed(t *testing.T) {
	fc := newFakeResetConn()
	dm := newTestMgr(t, fc)
	ctx, cancel := context.WithCancel(context.Background())
	dg := &dialogue{ctx: ctx}
	const id uint64 = 9
	dm.dialogues[id] = dg

	// One healthy update is flushed.
	dm.returnCredit(dg, id, 100, 1)
	waitUntil(t, time.Second, func() bool { return len(fc.windows()) == 1 })

	// Queue another, then cancel before the writer picks it up.
	dm.returnCredit(dg, id, 50, 1)
	cancel()
	waitUntil(t, time.Second, func() bool {
		dm.creditMu.Lock()
		_, dead := dm.terminated[dg]
		dm.creditMu.Unlock()
		return dead
	})

	// Racing late returns after close are dropped, not written.
	dm.returnCredit(dg, id, 60, 1)
	dm.returnCredit(dg, id, 70, 1)
	time.Sleep(100 * time.Millisecond)
	if n := len(fc.windows()); n != 1 {
		t.Fatalf("WindowUpdate written after close: %d (want 1)", n)
	}
}

func waitUntil(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}
