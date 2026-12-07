package control_test

// Acceptance suite for the channel lifecycle convergence contract (A1-A8):
//
//	A1 single StopStream -> exactly one service.EndStream and one
//	   orchestrator.StopStream per incarnation, state removed.
//	A2 concurrent StopStream callers -> exactly one end notification each,
//	   all calls succeed, no panic / race.
//	A3 consecutive heartbeat failures -> the same convergence path as a
//	   normal stop, both external ends notified exactly once.
//	A4 a stop that lands while a heartbeat round is in flight waits for the
//	   round; no report is emitted after the stop completes.
//	A5 stop then restart the same channel -> new StreamID; reports target
//	   the new incarnation; old stop/heartbeat state is not inherited.
//	A6 Shutdown stops every active channel and waits for completion.
//	A7 stopping a channel that was never started returns nil and calls no
//	   external end.
//	A8 an external end call that errors is still delivered exactly once;
//	   repeated stops do not retry it and the channel converges/reopens.
//
// All external dependencies are in-process fakes recording call counts and
// total order; no real service or orchestrator is contacted.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Glimesh/waveguide/config"
	"github.com/Glimesh/waveguide/pkg/control"
	"github.com/Glimesh/waveguide/pkg/orchestrator"
	"github.com/Glimesh/waveguide/pkg/service"
	"github.com/Glimesh/waveguide/pkg/types"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Shared ordered recorder
// ---------------------------------------------------------------------------

type lcEventKind string

const (
	lcEvtServiceStart    lcEventKind = "service.StartStream"
	lcEvtServiceEnd      lcEventKind = "service.EndStream"
	lcEvtServiceMetadata lcEventKind = "service.UpdateStreamMetadata"
	lcEvtServiceJPEG     lcEventKind = "service.SendJpegPreviewImage"
	lcEvtOrchStart       lcEventKind = "orchestrator.StartStream"
	lcEvtOrchStop        lcEventKind = "orchestrator.StopStream"
	lcEvtOrchHeartbeat   lcEventKind = "orchestrator.Heartbeat"
)

type lcEvent struct {
	Seq      int64
	Kind     lcEventKind
	Channel  types.ChannelID
	StreamID types.StreamID
	Detail   string
}

type lcRecorder struct {
	mu     sync.Mutex
	seq    int64
	events []lcEvent
}

func (r *lcRecorder) record(kind lcEventKind, channel types.ChannelID, streamID types.StreamID, detail string) lcEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	ev := lcEvent{Seq: r.seq, Kind: kind, Channel: channel, StreamID: streamID, Detail: detail}
	r.events = append(r.events, ev)
	return ev
}

func (r *lcRecorder) snapshot() []lcEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]lcEvent, len(r.events))
	copy(out, r.events)
	return out
}

func (r *lcRecorder) countKind(kind lcEventKind) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.events {
		if ev.Kind == kind {
			n++
		}
	}
	return n
}

// lastSeqFor returns the highest sequence number of events matching kind and
// optionally a stream id (pass 0 to ignore stream id).
func (r *lcRecorder) lastSeq(kind lcEventKind, streamID types.StreamID) (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var last int64
	found := false
	for _, ev := range r.events {
		if ev.Kind != kind {
			continue
		}
		if streamID != 0 && ev.StreamID != streamID {
			continue
		}
		last = ev.Seq
		found = true
	}
	return last, found
}

// ---------------------------------------------------------------------------
// Recording fake service
// ---------------------------------------------------------------------------

type lcMetadataRecord struct {
	StreamID types.StreamID
	At       int64
}

type lcFakeService struct {
	rec *lcRecorder

	// nextStreamID is accessed via atomic.AddUint32.
	nextStreamID uint32

	mu            sync.Mutex
	startChannels []types.ChannelID
	endStreamIDs  []types.StreamID
	metadata      []lcMetadataRecord
	jpegStreamIDs []types.StreamID
	hmacCalls     int

	startErr    error
	endErr      error
	metadataErr error
	jpegErr     error

	// BeforeMetadata, if set, is invoked (outside the fake lock) immediately
	// after a metadata call has been recorded.
	BeforeMetadata func()
	// BlockMetadata, if non-nil, makes UpdateStreamMetadata block until the
	// channel is closed. Used to hold a heartbeat round in flight.
	BlockMetadata <-chan struct{}
}

func newLCFakeService(rec *lcRecorder) *lcFakeService {
	return &lcFakeService{rec: rec, nextStreamID: 1000}
}

var _ service.Service = (*lcFakeService)(nil)

func (f *lcFakeService) SetLogger(_ logrus.FieldLogger) {}
func (f *lcFakeService) Name() string                   { return "lc-fake-service" }
func (f *lcFakeService) Connect() error                 { return nil }
func (f *lcFakeService) GetHmacKey(channelID types.ChannelID) ([]byte, error) {
	f.mu.Lock()
	f.hmacCalls++
	f.mu.Unlock()
	return []byte(fmt.Sprintf("key-%d", channelID)), nil
}

func (f *lcFakeService) StartStream(channelID types.ChannelID) (types.StreamID, error) {
	id := types.StreamID(atomic.AddUint32(&f.nextStreamID, 1))
	f.rec.record(lcEvtServiceStart, channelID, id, "")
	f.mu.Lock()
	f.startChannels = append(f.startChannels, channelID)
	f.mu.Unlock()
	if f.startErr != nil {
		return 0, f.startErr
	}
	return id, nil
}

func (f *lcFakeService) EndStream(streamID types.StreamID) error {
	f.rec.record(lcEvtServiceEnd, 0, streamID, "")
	f.mu.Lock()
	f.endStreamIDs = append(f.endStreamIDs, streamID)
	err := f.endErr
	f.mu.Unlock()
	return err
}

func (f *lcFakeService) UpdateStreamMetadata(streamID types.StreamID, _ types.StreamMetadata) error {
	f.rec.record(lcEvtServiceMetadata, 0, streamID, "")
	f.mu.Lock()
	f.metadata = append(f.metadata, lcMetadataRecord{StreamID: streamID, At: time.Now().UnixNano()})
	err := f.metadataErr
	block := f.BlockMetadata
	before := f.BeforeMetadata
	f.mu.Unlock()

	if before != nil {
		before()
	}
	if block != nil {
		<-block
	}
	return err
}

func (f *lcFakeService) SendJpegPreviewImage(streamID types.StreamID, img []byte) error {
	f.rec.record(lcEvtServiceJPEG, 0, streamID, fmt.Sprintf("bytes=%d", len(img)))
	f.mu.Lock()
	f.jpegStreamIDs = append(f.jpegStreamIDs, streamID)
	err := f.jpegErr
	f.mu.Unlock()
	return err
}

func (f *lcFakeService) endIDs() []types.StreamID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]types.StreamID(nil), f.endStreamIDs...)
}

func (f *lcFakeService) metadataIDs() []types.StreamID {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]types.StreamID, len(f.metadata))
	for i, m := range f.metadata {
		out[i] = m.StreamID
	}
	return out
}

func (f *lcFakeService) metadataCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.metadata)
}

func (f *lcFakeService) endCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.endStreamIDs)
}

// ---------------------------------------------------------------------------
// Recording fake orchestrator
// ---------------------------------------------------------------------------

type lcStopCall struct {
	Channel  types.ChannelID
	StreamID types.StreamID
}

type lcFakeOrchestrator struct {
	rec *lcRecorder

	mu                sync.Mutex
	startCalls        []lcStopCall
	stopCalls         []lcStopCall
	heartbeatChannels []types.ChannelID

	startErr     error
	stopErr      error
	heartbeatErr error
}

func newLCFakeOrchestrator(rec *lcRecorder) *lcFakeOrchestrator {
	return &lcFakeOrchestrator{rec: rec}
}

var _ orchestrator.Orchestrator = (*lcFakeOrchestrator)(nil)

func (o *lcFakeOrchestrator) SetLogger(_ logrus.FieldLogger) {}
func (o *lcFakeOrchestrator) Name() string                   { return "lc-fake-orchestrator" }
func (o *lcFakeOrchestrator) Connect() error                 { return nil }
func (o *lcFakeOrchestrator) Close() error                   { return nil }

func (o *lcFakeOrchestrator) StartStream(channelID types.ChannelID, streamID types.StreamID) error {
	o.rec.record(lcEvtOrchStart, channelID, streamID, "")
	o.mu.Lock()
	o.startCalls = append(o.startCalls, lcStopCall{channelID, streamID})
	err := o.startErr
	o.mu.Unlock()
	return err
}

func (o *lcFakeOrchestrator) StopStream(channelID types.ChannelID, streamID types.StreamID) error {
	o.rec.record(lcEvtOrchStop, channelID, streamID, "")
	o.mu.Lock()
	o.stopCalls = append(o.stopCalls, lcStopCall{channelID, streamID})
	err := o.stopErr
	o.mu.Unlock()
	return err
}

func (o *lcFakeOrchestrator) Heartbeat(channelID types.ChannelID) error {
	o.rec.record(lcEvtOrchHeartbeat, channelID, 0, "")
	o.mu.Lock()
	o.heartbeatChannels = append(o.heartbeatChannels, channelID)
	err := o.heartbeatErr
	o.mu.Unlock()
	return err
}

func (o *lcFakeOrchestrator) stopCallsList() []lcStopCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]lcStopCall(nil), o.stopCalls...)
}

func (o *lcFakeOrchestrator) heartbeatCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.heartbeatChannels)
}

// ---------------------------------------------------------------------------
// Test harness helpers
// ---------------------------------------------------------------------------

func newLCLifecycleControl(
	t *testing.T,
	svc *lcFakeService,
	orc *lcFakeOrchestrator,
	opts ...control.Option,
) *control.Control {
	t.Helper()

	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	baseOpts := []control.Option{
		control.WithService(svc),
		control.WithOrchestrator(orc),
		control.WithHeartbeatInterval(10 * time.Millisecond),
		control.WithHeartbeatFailureThreshold(3),
		control.WithoutMediaIngest(),
	}
	baseOpts = append(baseOpts, opts...)

	ctrl, err := control.NewWithOptions(ctx, config.Config{}, "lc-test-host", logger, baseOpts...)
	require.NoError(t, err)

	// Belt-and-braces cleanup: individual tests also call Shutdown explicitly
	// where A6 is the subject; Shutdown is single-flight so the cleanup call
	// is a harmless no-op afterwards.
	t.Cleanup(func() { ctrl.Shutdown() })
	return ctrl
}

func waitForLC(t *testing.T, timeout time.Duration, cond func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.True(t, cond(), "timed out waiting for: %s", message)
}

// assertCountsStable sleeps for window and fails if either fake records new
// calls. Used to prove a heartbeat goroutine has fully stopped.
func assertCountsStable(t *testing.T, svc *lcFakeService, orc *lcFakeOrchestrator, window time.Duration) {
	t.Helper()
	meta := svc.metadataCount()
	jpeg := len(svc.jpegIDs())
	hb := orc.heartbeatCount()
	time.Sleep(window)
	require.Equal(t, meta, svc.metadataCount(), "new metadata reports during quiet window")
	require.Equal(t, jpeg, len(svc.jpegIDs()), "new thumbnail reports during quiet window")
	require.Equal(t, hb, orc.heartbeatCount(), "new orchestrator heartbeats during quiet window")
}

func (f *lcFakeService) jpegIDs() []types.StreamID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]types.StreamID(nil), f.jpegStreamIDs...)
}

func lcStart(t *testing.T, ctrl *control.Control, channel types.ChannelID) *control.Stream {
	t.Helper()
	s, err := ctrl.StartStream(channel)
	require.NoError(t, err)
	require.NotNil(t, s)
	return s
}

// ---------------------------------------------------------------------------
// A1 + A7: single stop converges exactly once and unknown stops are no-ops
// ---------------------------------------------------------------------------

func TestLifecycle_A1_SingleStopNotifiesOnceAndRemovesState(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 42
	s := lcStart(t, ctrl, channel)
	streamID := s.StreamID
	require.NotZero(t, streamID)

	// Heartbeat is live and reporting against this incarnation.
	waitForLC(t, 5*time.Second, func() bool { return svc.metadataCount() >= 1 }, "first metadata report")

	require.NoError(t, ctrl.StopStream(channel))

	// Exactly one terminal notification on each external system, with the
	// stream ID assigned to this incarnation.
	require.Equal(t, []types.StreamID{streamID}, svc.endIDs(), "service EndStream calls")
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: streamID}}, orc.stopCallsList(), "orchestrator StopStream calls")
	require.Equal(t, 1, rec.countKind(lcEvtServiceEnd))
	require.Equal(t, 1, rec.countKind(lcEvtOrchStop))

	// State removed: tracks lookup fails and repeat stops succeed.
	_, err := ctrl.GetTracks(channel)
	require.Error(t, err)
	for i := 0; i < 5; i++ {
		require.NoError(t, ctrl.StopStream(channel))
	}
	require.Equal(t, []types.StreamID{streamID}, svc.endIDs(), "repeat stops must not re-notify service")
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: streamID}}, orc.stopCallsList(), "repeat stops must not re-notify orchestrator")

	// No reports escape after the stop completed.
	assertCountsStable(t, svc, orc, 250*time.Millisecond)
}

func TestLifecycle_A7_StopUnknownChannelReturnsSuccessWithoutCalls(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	require.NoError(t, ctrl.StopStream(999))
	require.NoError(t, ctrl.StopStream(999))
	require.Empty(t, svc.endIDs())
	require.Empty(t, orc.stopCallsList())
	require.Zero(t, rec.countKind(lcEvtServiceEnd))
	require.Zero(t, rec.countKind(lcEvtOrchStop))

	// Shutdown with no active channels must return promptly.
	done := make(chan struct{})
	go func() { ctrl.Shutdown(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown on empty control did not return")
	}
}

// ---------------------------------------------------------------------------
// A2: concurrent stops
// ---------------------------------------------------------------------------

func TestLifecycle_A2_ConcurrentStopsProduceExactlyOneNotification(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 7
	s := lcStart(t, ctrl, channel)
	streamID := s.StreamID

	waitForLC(t, 5*time.Second, func() bool { return orc.heartbeatCount() >= 1 }, "first orchestrator heartbeat")

	const n = 32
	var wg sync.WaitGroup
	errs := make(chan error, n+1)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- ctrl.StopStream(channel)
		}()
	}
	// One caller hammers from the main goroutine as well.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		errs <- ctrl.StopStream(channel)
	}()

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err, "every concurrent StopStream must succeed")
	}

	require.Equal(t, []types.StreamID{streamID}, svc.endIDs())
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: streamID}}, orc.stopCallsList())

	// Further sequential repeats remain idempotent.
	for i := 0; i < 10; i++ {
		require.NoError(t, ctrl.StopStream(channel))
	}
	require.Len(t, svc.endIDs(), 1)
	require.Len(t, orc.stopCallsList(), 1)

	// Give any wrongly-surviving heartbeat time to tick; nothing may be emitted.
	metaBefore := svc.metadataCount()
	hbBefore := orc.heartbeatCount()
	time.Sleep(250 * time.Millisecond)
	require.Equal(t, metaBefore, svc.metadataCount(), "metadata reports after concurrent stop")
	require.Equal(t, hbBefore, orc.heartbeatCount(), "orchestrator heartbeats after concurrent stop")
}

// ---------------------------------------------------------------------------
// A4: stop while a heartbeat round is in flight
// ---------------------------------------------------------------------------

func TestLifecycle_A4_StopWaitsForInFlightRoundAndNoReportsAfter(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)

	metaEntered := make(chan struct{}, 1)
	releaseMeta := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseMeta:
		default:
			close(releaseMeta)
		}
	})
	svc.BeforeMetadata = func() {
		select {
		case metaEntered <- struct{}{}:
		default:
		}
	}
	svc.BlockMetadata = releaseMeta

	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 5
	s := lcStart(t, ctrl, channel)
	streamID := s.StreamID

	// Wait until the heartbeat round is blocked inside the metadata report.
	select {
	case <-metaEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat metadata call never started")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- ctrl.StopStream(channel) }()

	// While the round is in flight, convergence must not complete and must
	// not have sent the terminal notifications yet.
	select {
	case err := <-stopDone:
		t.Fatalf("StopStream completed while heartbeat round in flight: %v", err)
	case <-time.After(120 * time.Millisecond):
	}
	require.Equal(t, 0, svc.endCount(), "EndStream must wait for the heartbeat round")
	require.Empty(t, orc.stopCallsList(), "orchestrator StopStream must wait for the heartbeat round")

	// Release the blocked report; the round (including the orchestrator
	// heartbeat that follows metadata) runs to completion, then convergence
	// sends the end notifications.
	close(releaseMeta)
	select {
	case err := <-stopDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("StopStream did not complete after releasing in-flight report")
	}

	// Exactly one end each.
	require.Equal(t, []types.StreamID{streamID}, svc.endIDs())
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: streamID}}, orc.stopCallsList())

	// Total-order invariant: every report event of this incarnation precedes
	// its terminal end events.
	events := rec.snapshot()
	var endSeq int64 = -1
	for _, ev := range events {
		if ev.Kind == lcEvtServiceEnd && ev.StreamID == streamID {
			endSeq = ev.Seq
		}
	}
	require.NotEqual(t, int64(-1), endSeq, "service end event missing")
	for _, ev := range events {
		if ev.StreamID == streamID &&
			(ev.Kind == lcEvtServiceMetadata || ev.Kind == lcEvtServiceJPEG) &&
			ev.Seq > endSeq {
			t.Fatalf("report %+v emitted after EndStream seq=%d", ev, endSeq)
		}
		if ev.Kind == lcEvtOrchHeartbeat && ev.Channel == channel && ev.Seq > endSeq {
			// Orchestrator heartbeat carries no stream id; it belongs to the
			// only incarnation on this channel in this test.
			t.Fatalf("orchestrator heartbeat %+v emitted after EndStream seq=%d", ev, endSeq)
		}
		if ev.Kind == lcEvtOrchStop && ev.Channel == channel && ev.Seq < endSeq {
			t.Fatalf("orchestrator stop %+v ordering relative to service end", ev)
		}
	}

	// After completion the heartbeat loop is joined: no further events.
	quietStart := len(rec.snapshot())
	time.Sleep(250 * time.Millisecond)
	require.Len(t, rec.snapshot(), quietStart, "new events emitted after stop completed")
}

// ---------------------------------------------------------------------------
// A3: heartbeat failure threshold -> unified convergence
// ---------------------------------------------------------------------------

func TestLifecycle_A3_HeartbeatFailuresTriggerUnifiedStop(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	svc.metadataErr = errors.New("fake service metadata unavailable")
	orc.heartbeatErr = errors.New("fake orchestrator heartbeat unavailable")

	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 11
	s := lcStart(t, ctrl, channel)
	streamID := s.StreamID

	// The threshold path must deliver both terminal notifications.
	waitForLC(t, 10*time.Second, func() bool {
		return svc.endCount() == 1 && len(orc.stopCallsList()) == 1
	}, "heartbeat-failure convergence to deliver both end notifications")

	require.Equal(t, []types.StreamID{streamID}, svc.endIDs())
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: streamID}}, orc.stopCallsList())

	// The failing rounds really happened (at least threshold rounds).
	require.GreaterOrEqual(t, svc.metadataCount(), 3, "expected repeated failed metadata rounds")
	require.GreaterOrEqual(t, orc.heartbeatCount(), 3, "expected repeated failed orchestrator heartbeats")

	// Let any delayed duplicate convergence attempt run; counts stay at one.
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, 1, svc.endCount(), "heartbeat-triggered stop must notify service exactly once")
	require.Len(t, orc.stopCallsList(), 1, "heartbeat-triggered stop must notify orchestrator exactly once")

	// State is cleaned and repeat stops are successful no-ops.
	_, err := ctrl.GetTracks(channel)
	require.Error(t, err)
	require.NoError(t, ctrl.StopStream(channel))
	require.Equal(t, 1, svc.endCount())
	require.Len(t, orc.stopCallsList(), 1)

	// Ordering: the terminal events come after the failure reports.
	events := rec.snapshot()
	var endSeq int64
	for _, ev := range events {
		if ev.Kind == lcEvtServiceEnd && ev.StreamID == streamID {
			endSeq = ev.Seq
		}
	}
	require.NotZero(t, endSeq)
	for _, ev := range events {
		if ev.Kind == lcEvtServiceMetadata && ev.StreamID == streamID && ev.Seq > endSeq {
			t.Fatalf("metadata report after convergence end: %+v", ev)
		}
	}
}

// ---------------------------------------------------------------------------
// A5: stop then restart -> fresh stream identity and heartbeat state
// ---------------------------------------------------------------------------

func TestLifecycle_A5_RestartUsesNewStreamIDAndFreshHeartbeat(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 21

	first := lcStart(t, ctrl, channel)
	id1 := first.StreamID
	require.NotZero(t, id1)
	waitForLC(t, 5*time.Second, func() bool {
		return svc.metadataCount() >= 2
	}, "metadata reports on first incarnation")

	require.NoError(t, ctrl.StopStream(channel))
	require.Equal(t, []types.StreamID{id1}, svc.endIDs())

	// Quiet window: old incarnation heartbeat is gone.
	oldMeta := svc.metadataCount()
	oldHB := orc.heartbeatCount()
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, oldMeta, svc.metadataCount())
	require.Equal(t, oldHB, orc.heartbeatCount())

	// Reopen the same channel.
	second := lcStart(t, ctrl, channel)
	id2 := second.StreamID
	require.NotZero(t, id2)
	require.NotEqual(t, id1, id2, "restart must mint a new StreamID")
	require.False(t, second.Stopped(), "new incarnation must not inherit the old stop marker")

	// Heartbeat/metadata on the new incarnation must target the new StreamID.
	waitForLC(t, 5*time.Second, func() bool {
		ids := svc.metadataIDs()
		n := 0
		for _, id := range ids {
			if id == id2 {
				n++
			}
		}
		return n >= 3
	}, "metadata reports on second incarnation")

	// Every metadata call observed after the restart carries the new StreamID;
	// the total-order scan below asserts this on the recorder sequence.

	// Total-order assertions across incarnations.
	events := rec.snapshot()
	var start2Seq, end1Seq, start1Seq int64 = -1, -1, -1
	for _, ev := range events {
		switch {
		case ev.Kind == lcEvtServiceStart && ev.Channel == channel && ev.StreamID == id1:
			start1Seq = ev.Seq
		case ev.Kind == lcEvtServiceEnd && ev.StreamID == id1:
			end1Seq = ev.Seq
		case ev.Kind == lcEvtServiceStart && ev.Channel == channel && ev.StreamID == id2:
			start2Seq = ev.Seq
		}
	}
	require.True(t, start1Seq < end1Seq && end1Seq < start2Seq,
		"ordering should be start1(%d) < end1(%d) < start2(%d)", start1Seq, end1Seq, start2Seq)

	for _, ev := range events {
		if ev.Kind == lcEvtServiceMetadata && ev.Seq > start2Seq {
			require.Equal(t, id2, ev.StreamID, "post-restart metadata must use the new StreamID")
		}
		if ev.Kind == lcEvtOrchStart && ev.Seq > start2Seq {
			require.Equal(t, lcStopCall{Channel: channel, StreamID: id2}, lcStopCall{Channel: ev.Channel, StreamID: ev.StreamID})
		}
	}

	// Orchestrator heartbeats (channel-scoped by the existing interface) keep
	// flowing for the reopened channel, proving a fresh heartbeat loop.
	hbAfterRestart := 0
	for _, ev := range events {
		if ev.Kind == lcEvtOrchHeartbeat && ev.Channel == channel && ev.Seq > start2Seq {
			hbAfterRestart++
		}
	}
	require.GreaterOrEqual(t, hbAfterRestart, 2, "new heartbeat loop should emit orchestrator heartbeats")

	// Stop the second incarnation and verify the full pair of ends.
	require.NoError(t, ctrl.StopStream(channel))
	require.Equal(t, []types.StreamID{id1, id2}, svc.endIDs(), "one EndStream per incarnation")
	require.Equal(t, []lcStopCall{
		{Channel: channel, StreamID: id1},
		{Channel: channel, StreamID: id2},
	}, orc.stopCallsList(), "one orchestrator StopStream per incarnation")
}

func TestLifecycle_A5_RepeatedRestartCyclesStayIsolated(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 77
	var expectedIDs []types.StreamID

	for cycle := 0; cycle < 4; cycle++ {
		s := lcStart(t, ctrl, channel)
		id := s.StreamID
		for _, prev := range expectedIDs {
			require.NotEqual(t, prev, id, "cycle %d reused a stream id", cycle)
		}
		expectedIDs = append(expectedIDs, id)

		waitForLC(t, 3*time.Second, func() bool {
			for _, mid := range svc.metadataIDs() {
				if mid == id {
					return true
				}
			}
			return false
		}, fmt.Sprintf("metadata in cycle %d", cycle))

		require.NoError(t, ctrl.StopStream(channel))
		require.True(t, s.Stopped(), "stopped incarnation reports stopped")
	}

	require.Equal(t, expectedIDs, svc.endIDs())
	stops := orc.stopCallsList()
	require.Len(t, stops, len(expectedIDs))
	for i, id := range expectedIDs {
		require.Equal(t, lcStopCall{Channel: channel, StreamID: id}, stops[i])
	}

	// Channel is free for one more start after all cycles.
	s := lcStart(t, ctrl, channel)
	require.NotContains(t, expectedIDs, s.StreamID)
	require.NoError(t, ctrl.StopStream(channel))
}

// ---------------------------------------------------------------------------
// A6: process exit Shutdown
// ---------------------------------------------------------------------------

func TestLifecycle_A6_ShutdownStopsAllActiveChannelsAndWaits(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	channels := []types.ChannelID{101, 102, 103, 104, 105}
	ids := make(map[types.ChannelID]types.StreamID, len(channels))
	for _, ch := range channels {
		s := lcStart(t, ctrl, ch)
		ids[ch] = s.StreamID
	}

	// Let all heartbeat loops run at least one round.
	waitForLC(t, 5*time.Second, func() bool { return orc.heartbeatCount() >= len(channels) }, "all heartbeats")

	shutdownDone := make(chan struct{})
	go func() {
		ctrl.Shutdown()
		close(shutdownDone)
	}()
	select {
	case <-shutdownDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not complete before timeout")
	}

	for _, ch := range channels {
		wantID := ids[ch]
		require.Contains(t, svc.endIDs(), wantID, "service EndStream for channel %d", ch)
		require.Contains(t, orc.stopCallsList(), lcStopCall{Channel: ch, StreamID: wantID}, "orch Stop for channel %d", ch)
		_, err := ctrl.GetTracks(ch)
		require.Error(t, err, "channel %d should be removed", ch)
	}

	// Exactly once per channel across both systems.
	require.Len(t, svc.endIDs(), len(channels))
	require.Len(t, orc.stopCallsList(), len(channels))
}

func TestLifecycle_A6b_ShutdownRacesWithConcurrentStops(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	channels := []types.ChannelID{201, 202, 203, 204}
	ids := make(map[types.ChannelID]types.StreamID)
	for _, ch := range channels {
		s := lcStart(t, ctrl, ch)
		ids[ch] = s.StreamID
	}
	waitForLC(t, 5*time.Second, func() bool { return svc.metadataCount() >= len(channels) }, "metadata before shutdown race")

	var wg sync.WaitGroup
	for _, ch := range channels {
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(ch types.ChannelID) {
				defer wg.Done()
				_ = ctrl.StopStream(ch)
			}(ch)
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctrl.Shutdown()
	}()
	wg.Wait()

	for _, ch := range channels {
		require.Equal(t, 1, countEndForStream(svc, ids[ch]), "exactly one service end for %d", ch)
		require.Equal(t, 1, countOrchStop(orc, ch, ids[ch]), "exactly one orch stop for %d", ch)
	}
}

func countEndForStream(svc *lcFakeService, id types.StreamID) int {
	n := 0
	for _, got := range svc.endIDs() {
		if got == id {
			n++
		}
	}
	return n
}

func countOrchStop(orc *lcFakeOrchestrator, ch types.ChannelID, id types.StreamID) int {
	n := 0
	for _, call := range orc.stopCallsList() {
		if call == (lcStopCall{Channel: ch, StreamID: id}) {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// A8: external end error -> no retry / duplicate, still converges and reopens
// ---------------------------------------------------------------------------

func TestLifecycle_A8_EndErrorIsNotRetriedAndChannelConverges(t *testing.T) {
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	svc.endErr = errors.New("fake service EndStream failure")

	ctrl := newLCLifecycleControl(t, svc, orc)

	const channel types.ChannelID = 31
	s := lcStart(t, ctrl, channel)
	id1 := s.StreamID
	waitForLC(t, 5*time.Second, func() bool { return svc.metadataCount() >= 1 }, "metadata before failing end")

	// The stop call itself stays a successful convergence from the caller's
	// perspective; the external error is logged and the end call is not retried.
	require.NoError(t, ctrl.StopStream(channel))

	// Concurrent + repeated stops must not produce a second EndStream even
	// though the first one "failed".
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = ctrl.StopStream(channel)
		}()
	}
	wg.Wait()
	for i := 0; i < 5; i++ {
		require.NoError(t, ctrl.StopStream(channel))
	}

	require.Equal(t, []types.StreamID{id1}, svc.endIDs(), "failed EndStream must be attempted exactly once")
	require.Equal(t, []lcStopCall{{Channel: channel, StreamID: id1}}, orc.stopCallsList())

	// The channel converged and can be reopened with a fresh identity.
	_, err := ctrl.GetTracks(channel)
	require.Error(t, err)

	s2 := lcStart(t, ctrl, channel)
	require.NotEqual(t, id1, s2.StreamID)
	require.False(t, s2.Stopped())
	require.NoError(t, ctrl.StopStream(channel))
	require.Len(t, svc.endIDs(), 2, "new incarnation gets its own end notification")
	require.Equal(t, id1, svc.endIDs()[0])
}

// ---------------------------------------------------------------------------
// Stress: many channels × concurrent stops under the race detector
// ---------------------------------------------------------------------------

func TestLifecycle_StressManyChannelsConcurrentStops(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in -short mode")
	}
	rec := &lcRecorder{}
	svc := newLCFakeService(rec)
	orc := newLCFakeOrchestrator(rec)
	ctrl := newLCLifecycleControl(t, svc, orc)

	const channels = 25
	ids := make(map[types.ChannelID]types.StreamID)
	for ch := types.ChannelID(1); ch <= channels; ch++ {
		s := lcStart(t, ctrl, ch)
		ids[ch] = s.StreamID
	}

	var wg sync.WaitGroup
	for ch := types.ChannelID(1); ch <= channels; ch++ {
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(ch types.ChannelID) {
				defer wg.Done()
				_ = ctrl.StopStream(ch)
			}(ch)
		}
	}
	wg.Wait()

	require.Len(t, svc.endIDs(), channels)
	require.Len(t, orc.stopCallsList(), channels)
	for ch := types.ChannelID(1); ch <= channels; ch++ {
		require.Equal(t, 1, countEndForStream(svc, ids[ch]))
		require.Equal(t, 1, countOrchStop(orc, ch, ids[ch]))
	}
}
