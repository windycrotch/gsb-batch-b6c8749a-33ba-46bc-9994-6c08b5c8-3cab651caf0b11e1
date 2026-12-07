package multiplexer

import (
	"bytes"
	"context"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/singchia/geminio/conn"
	"github.com/singchia/geminio/packet"
)

// goroutineLeak snapshots goroutine stacks and fails if any stack containing
// the multiplexer package frames remains after teardown.
type goroutineLeak struct{ t *testing.T }

func newLeakCheck(t *testing.T) *goroutineLeak { return &goroutineLeak{t: t} }

func (g *goroutineLeak) assertDrained() {
	g.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var live []string
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		live = nil
		for _, block := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.Contains(block, "github.com/singchia/geminio/multiplexer.") ||
				strings.Contains(block, "goroutineLeak)") ||
				strings.Contains(block, "TestE2EForceCloseReleasesPressureWaiters") {
				continue
			}
			live = append(live, block)
		}
		if len(live) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	g.t.Fatalf("multiplexer goroutines leaked after close:\n%s", strings.Join(live, "\n---\n"))
}

// recordingConn records every frame written to the wire.
type recordingConn struct {
	*conn.ServerConn
	mu      sync.Mutex
	written []packet.Packet
}

func (c *recordingConn) WriteContext(ctx context.Context, p packet.Packet) error {
	c.mu.Lock()
	c.written = append(c.written, p)
	c.mu.Unlock()
	return c.ServerConn.WriteContext(ctx, p)
}

func (c *recordingConn) WriteResetContext(ctx context.Context, p *packet.StreamResetPacket) error {
	c.mu.Lock()
	c.written = append(c.written, p)
	c.mu.Unlock()
	return c.ServerConn.WriteResetContext(ctx, p)
}

func (c *recordingConn) snapshot() []packet.Packet {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]packet.Packet, len(c.written))
	copy(out, c.written)
	return out
}

// livePair wires two dialogue managers over a real net.Pipe connection with the
// FlowControlV1/StreamResetV1 capabilities negotiated by conn.NewClientConn /
// NewServerConn. The server-side conn optionally records every outbound frame.
func livePair(t *testing.T, rec *recordingConn) (*dialogueMgr, *dialogueMgr) {
	t.Helper()
	a, b := net.Pipe()
	ready := make(chan *conn.ServerConn, 1)
	go func() {
		s, err := conn.NewServerConn(a)
		if err != nil {
			ready <- nil
			return
		}
		ready <- s
	}()
	cc, err := conn.NewClientConn(b)
	if err != nil {
		t.Fatal(err)
	}
	sc := <-ready
	if sc == nil {
		t.Fatal("server handshake failed")
	}
	var serverCn conn.Conn = sc
	if rec != nil {
		rec.ServerConn = sc
		serverCn = rec
	}
	cm, err := NewDialogueMgr(cc, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	sm, err := NewDialogueMgr(serverCn, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	cdm := cm.(*dialogueMgr)
	sdm := sm.(*dialogueMgr)
	t.Cleanup(func() {
		cdm.flowCancel()
		sdm.flowCancel()
		cc.ForceClose()
		sc.ForceClose()
	})
	return cdm, sdm
}

// Acceptance 1: normal large-packet transfer must never deadlock. The receiver
// consumes packets one at a time; batched credit returns have to keep enough
// budget for the next legal full-size packet without trailing traffic.
func TestE2ELargePacketsNeverDeadlock(t *testing.T) {
	rec := &recordingConn{}
	cdm, sdm := livePair(t, rec)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	d, err := cdm.OpenDialogueContext(ctx, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := sdm.AcceptDialogue()
	if err != nil {
		t.Fatal(err)
	}
	pf := d.(*dialogue).pf
	id := d.DialogueID()

	// Maximum legal stream payload: outgoingCost = data + 22 <= 10MiB + 14.
	const maxPayload = packet.MaxDecodablePacketLen - 8
	big := bytes.Repeat([]byte{0xab}, maxPayload)
	const rounds = 4

	sendErr := make(chan error, 1)
	go func() {
		for i := 0; i < rounds; i++ {
			if e := d.Write(pf.NewStreamPacketWithSessionID(id, big)); e != nil {
				sendErr <- e
				return
			}
		}
		sendErr <- nil
	}()

	for i := 0; i < rounds; i++ {
		select {
		case p := <-peer.ReadC():
			sp, ok := p.(*packet.StreamPacket)
			if !ok {
				t.Fatalf("got %T, want stream packet", p)
			}
			if len(sp.Data) != maxPayload || sp.Data[0] != 0xab || sp.Data[maxPayload-1] != 0xab {
				t.Fatalf("round %d payload mismatch", i)
			}
		case <-ctx.Done():
			t.Fatalf("round %d stalled waiting for large packet: %v", i, ctx.Err())
		}
	}
	select {
	case err := <-sendErr:
		if err != nil {
			t.Fatalf("sender stalled on credit: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("sender never completed all large packets")
	}

	// The reverse direction must recover credit as well.
	echo := []byte("window recovered")
	go func() { _ = peer.Write(pf.NewStreamPacketWithSessionID(peer.DialogueID(), echo)) }()
	select {
	case p := <-d.ReadC():
		if got := p.(*packet.StreamPacket).Data; !bytes.Equal(got, echo) {
			t.Fatalf("reverse payload mismatch: %q", got)
		}
	case <-ctx.Done():
		t.Fatal("reverse direction stalled after bulk transfer")
	}
}

// Acceptance 2: after a stream is aborted, no WindowUpdate for its ID may be
// written to the wire, even though data packets keep arriving while Abort runs.
func TestE2ENoCreditUpdateAfterAbort(t *testing.T) {
	for round := 0; round < 10; round++ {
		rec := &recordingConn{}
		cdm, sdm := livePair(t, rec)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)

		d, err := cdm.OpenDialogueContext(ctx, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		peer, err := sdm.AcceptDialogue()
		if err != nil {
			t.Fatal(err)
		}
		id := peer.DialogueID()
		pf := d.(*dialogue).pf
		pd := peer.(*dialogue)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			// Enough packets to cross the 32-return batching threshold several
			// times while abort is in flight.
			for i := 0; i < 128; i++ {
				if e := d.Write(pf.NewStreamPacketWithSessionID(id, []byte("xy"))); e != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			pd.Abort()
		}()
		wg.Wait()

		// Drain post-abort packets so handlePkt keeps consuming and would expose
		// any wrongly queued credit return.
		drainUntil := time.Now().Add(150 * time.Millisecond)
		for time.Now().Before(drainUntil) {
			select {
			case <-pd.readInCh:
			default:
				time.Sleep(time.Millisecond)
			}
		}
		time.Sleep(50 * time.Millisecond)

		sawReset := false
		for _, p := range rec.snapshot() {
			switch rp := p.(type) {
			case *packet.StreamResetPacket:
				if rp.DialogueID == id {
					sawReset = true
				}
			case *packet.WindowUpdatePacket:
				if rp.DialogueID == id && sawReset {
					t.Fatalf("round %d: WindowUpdate for aborted dialogue %d after reset", round, id)
				}
			}
		}
		if !sawReset {
			t.Fatalf("round %d: reset never reached the wire", round)
		}
		cancel()
	}
}

// Acceptance 3: once reset backlog falls from high to low water, every blocked
// opener is woken and proceeds; admission keeps working afterwards.
func TestE2EResetPressureWakesAllWaiters(t *testing.T) {
	c, s := contextTestPair(t)
	delayed := &delayedResetConn{ServerConn: s, release: make(chan struct{}), entered: make(chan struct{})}
	cm, err := NewDialogueMgr(c, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	sm, err := NewDialogueMgr(delayed, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	cd, sd := cm.(*dialogueMgr), sm.(*dialogueMgr)
	t.Cleanup(func() { close(cd.closeCh); close(sd.closeCh) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const streams = resetHighWater + 40
	dialogues := make([]*dialogue, 0, streams)
	peers := make([]Dialogue, 0, streams)
	for i := 0; i < streams; i++ {
		d, e := sd.OpenDialogueContext(ctx, nil, "")
		if e != nil {
			t.Fatal(e)
		}
		r, e := cd.AcceptDialogue()
		if e != nil {
			t.Fatal(e)
		}
		dialogues = append(dialogues, d.(*dialogue))
		peers = append(peers, r)
	}
	for _, d := range dialogues {
		if e := d.Abort(); e != nil {
			t.Fatal(e)
		}
	}
	awaitContextSignal(t, delayed.entered)

	// Multiple openers pile up behind the paused admission.
	const waiters = 8
	var wg sync.WaitGroup
	wg.Add(waiters)
	results := make(chan Dialogue, waiters)
	errs := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			d, e := sd.OpenDialogueContext(ctx, nil, "")
			if e != nil {
				errs <- e
				return
			}
			results <- d
		}()
	}
	// Guarantee all waiters actually park before the drain starts.
	deadline := time.Now().Add(5 * time.Second)
	for {
		sd.creditMu.Lock()
		paused := sd.resetPressure != nil
		sd.creditMu.Unlock()
		if paused {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pressure never engaged")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	select {
	case d := <-results:
		t.Fatalf("opener bypassed pressure: %v", d)
	default:
	}

	close(delayed.release)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("not all blocked openers resumed after the pressure drained")
	}
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatalf("opener failed after resume: %v", e)
		}
	}
	close(results)
	for d := range results {
		r, e := cd.AcceptDialogue()
		if e != nil {
			t.Fatal(e)
		}
		d.ForceClose()
		r.ForceClose()
	}
	// Admission remains functional after the pressure cycle.
	next, e := sd.OpenDialogueContext(ctx, nil, "")
	if e != nil {
		t.Fatal(e)
	}
	r, e := cd.AcceptDialogue()
	if e != nil {
		t.Fatal(e)
	}
	next.ForceClose()
	r.ForceClose()
	for _, p := range peers {
		p.ForceClose()
	}
}

// Acceptance 4: a force close while openers wait on reset pressure must release
// every waiter immediately with a closed error, and tear all goroutines down.
func TestE2EForceCloseReleasesPressureWaiters(t *testing.T) {
	leak := newLeakCheck(t)
	c, s := contextTestPair(t)
	delayed := &delayedResetConn{ServerConn: s, release: make(chan struct{}), entered: make(chan struct{})}
	cm, err := NewDialogueMgr(c, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	sm, err := NewDialogueMgr(delayed, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	cd, sd := cm.(*dialogueMgr), sm.(*dialogueMgr)
	// Full transport teardown: both managers' flowCtx and their readers.
	t.Cleanup(func() {
		cd.flowCancel()
		close(cd.closeCh)
		c.ForceClose()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	d, e := sd.OpenDialogueContext(ctx, nil, "")
	if e != nil {
		t.Fatal(e)
	}
	r, e := cd.AcceptDialogue()
	if e != nil {
		t.Fatal(e)
	}
	if e := d.(*dialogue).Abort(); e != nil {
		t.Fatal(e)
	}
	// A single abort does not cross high water. The writer is already stuck on
	// the first reset; build the remaining backlog in the pending counters/map
	// directly (no fake dialogues in the manager's routing tables) to mirror a
	// burst of aborts arriving while the transport cannot drain them.
	awaitContextSignal(t, delayed.entered)
	sd.creditMu.Lock()
	for i := uint64(0); i < resetHighWater; i++ {
		id := 2000 + i
		if _, exists := sd.resets[id]; !exists {
			sd.resetPending++
		}
		sd.resets[id] = packet.NewStreamResetPacket(id)
	}
	if sd.resetPending >= resetHighWater && sd.resetPressure == nil {
		sd.resetPressure = make(chan struct{})
	}
	paused := sd.resetPressure != nil
	sd.creditMu.Unlock()
	if !paused {
		t.Fatal("reset pressure did not engage")
	}

	const waiters = 8
	var wg sync.WaitGroup
	wg.Add(waiters)
	errs := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			_, e := sd.OpenDialogueContext(context.Background(), nil, "")
			errs <- e
		}()
	}
	time.Sleep(100 * time.Millisecond)

	// Force-close the transport: flowCtx cancellation must unblock every waiter.
	s.ForceClose()
	// Release the stuck reset writer so writeCredits can observe the canceled
	// flowCtx and exit; nothing should be written to a closed socket anyway.
	close(delayed.release)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waiters hung after force close")
	}
	close(errs)
	for e := range errs {
		if !errors.Is(e, ErrOperationOnClosedMultiplexer) {
			t.Fatalf("want closed-multiplexer error, got %v", e)
		}
	}
	// The credit writer and the manager must finish without leaking goroutines.
	select {
	case <-sd.creditDone:
	case <-time.After(5 * time.Second):
		t.Fatal("credit writer did not exit")
	}
	// Tear the surviving side down as a real End would and verify no multiplexer
	// goroutine (dialogue workers, readers, waiters) survives.
	select {
	case <-r.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("peer dialogue did not end")
	}
	leak.assertDrained()
}
