package control

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Glimesh/waveguide/config"
	orcdummy "github.com/Glimesh/waveguide/pkg/orchestrator/dummy"
	svcdummy "github.com/Glimesh/waveguide/pkg/service/dummy"
	"github.com/Glimesh/waveguide/pkg/types"
	"github.com/sirupsen/logrus"
)

// lcIntOrch is a minimal orchestrator.Orchestrator with configurable errors
// and call counters, used by white-box style tests that construct Control
// directly (as an external verifier might).
type lcIntOrch struct {
	mu           sync.Mutex
	stops        int
	heartbeats   int
	heartbeatErr error
	stopErr      error
}

func (o *lcIntOrch) Name() string                 { return "lc-int-orch" }
func (o *lcIntOrch) Connect() error               { return nil }
func (o *lcIntOrch) Close() error                 { return nil }
func (o *lcIntOrch) SetLogger(logrus.FieldLogger) {}
func (o *lcIntOrch) StartStream(types.ChannelID, types.StreamID) error {
	return nil
}
func (o *lcIntOrch) StopStream(types.ChannelID, types.StreamID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stops++
	return o.stopErr
}
func (o *lcIntOrch) Heartbeat(types.ChannelID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.heartbeats++
	return o.heartbeatErr
}

// TestLCInternal_ZeroValueControlIsUsable proves that a Control assembled as a
// plain struct literal (no constructor) does not panic on Start/Stop/Shutdown
// thanks to lazy defaults for context, logger and the streams map.
func TestLCInternal_ZeroValueControlIsUsable(t *testing.T) {
	ctrl := &Control{
		service:      svcdummy.New(svcdummy.Config{}),
		orchestrator: orcdummy.New(orcdummy.Config{}, "host"),
		log:          logrus.New(),
		// ingest left nil: no internal WHEP loop in this unit test.
	}

	s, err := ctrl.StartStream(1234)
	if err != nil {
		t.Fatalf("StartStream on zero-value Control failed: %v", err)
	}
	if s.StreamID == 0 {
		t.Fatal("expected dummy service to assign a stream id")
	}

	if err := ctrl.StopStream(1234); err != nil {
		t.Fatalf("StopStream failed: %v", err)
	}
	if _, err := ctrl.GetTracks(1234); err == nil {
		t.Fatal("channel should have been removed after stop")
	}

	// Reopen works on the same hand-built control and yields a fresh
	// incarnation (the stock dummy derives a deterministic id from the channel,
	// so identity here is the Stream value/lifecycle, not the numeric id).
	s2, err := ctrl.StartStream(1234)
	if err != nil {
		t.Fatalf("restart after stop failed: %v", err)
	}
	if s2 == s {
		t.Fatal("restart returned the previous Stream incarnation")
	}
	if s2.Stopped() {
		t.Fatal("new incarnation must not inherit the stopped state")
	}
	if err := ctrl.StopStream(1234); err != nil {
		t.Fatalf("second StopStream failed: %v", err)
	}

	ctrl.Shutdown() // must be a safe no-op-ish after all channels stopped
}

// TestLCInternal_DirectlyConfiguredTimingDrivesFailureConvergence shows that
// setting the timing fields on a literal Control works for fast failure
// convergence without going through Option helpers.
func TestLCInternal_DirectlyConfiguredTimingDrivesFailureConvergence(t *testing.T) {
	svc := &lcThumbService{} // full service.Service with no-op metadata/end
	orc := &lcIntOrch{heartbeatErr: errors.New("orch down")}

	ctrl := &Control{
		service:                   svc,
		orchestrator:              orc,
		log:                       logrus.New(),
		heartbeatInterval:         5 * time.Millisecond,
		heartbeatFailureThreshold: 2,
	}

	if _, err := ctrl.StartStream(4321); err != nil {
		t.Fatalf("StartStream: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		orc.mu.Lock()
		stops := orc.stops
		orc.mu.Unlock()
		if stops == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	orc.mu.Lock()
	stops := orc.stops
	hb := orc.heartbeats
	orc.mu.Unlock()
	if stops != 1 {
		t.Fatalf("expected exactly one orchestrator stop after failure threshold, got %d (heartbeats=%d)", stops, hb)
	}

	// Give any duplicate convergence a chance to run.
	time.Sleep(100 * time.Millisecond)
	orc.mu.Lock()
	stops = orc.stops
	orc.mu.Unlock()
	if stops != 1 {
		t.Fatalf("expected still exactly one orchestrator stop, got %d", stops)
	}
}

// lcIntGenService is a service.Service that mints increasing stream ids and
// records end calls, for incarnation-isolation tests.
type lcIntGenService struct {
	mu     sync.Mutex
	next   uint32
	starts []types.ChannelID
	ends   []types.StreamID
}

func (s *lcIntGenService) SetLogger(logrus.FieldLogger) {}
func (s *lcIntGenService) Name() string                 { return "lc-int-gen-service" }
func (s *lcIntGenService) Connect() error               { return nil }
func (s *lcIntGenService) GetHmacKey(types.ChannelID) ([]byte, error) {
	return []byte("k"), nil
}
func (s *lcIntGenService) StartStream(ch types.ChannelID) (types.StreamID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	s.starts = append(s.starts, ch)
	return types.StreamID(s.next), nil
}
func (s *lcIntGenService) EndStream(id types.StreamID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ends = append(s.ends, id)
	return nil
}
func (s *lcIntGenService) UpdateStreamMetadata(types.StreamID, types.StreamMetadata) error {
	return nil
}
func (s *lcIntGenService) SendJpegPreviewImage(types.StreamID, []byte) error { return nil }

func (s *lcIntGenService) endSnapshot() []types.StreamID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]types.StreamID(nil), s.ends...)
}

// TestLCInternal_StaleIngestFailureCannotStopNewIncarnation simulates a late
// ingest-loop failure from the OLD incarnation arriving after the channel was
// stopped and reopened. The stale callback converges its own captured
// incarnation only; the new stream must remain active and keep heartbeating.
func TestLCInternal_StaleIngestFailureCannotStopNewIncarnation(t *testing.T) {
	svc := &lcIntGenService{}
	orc := &lcIntOrch{}

	releaseOldIngest := make(chan struct{})
	var ingestMu sync.Mutex
	var ingestStreams []*Stream
	var ctrl *Control

	ingest := func(ctx context.Context, s *Stream) {
		ingestMu.Lock()
		idx := len(ingestStreams)
		ingestStreams = append(ingestStreams, s)
		ingestMu.Unlock()

		if idx == 0 {
			// The old ingest loop is still blocked when its channel is stopped
			// and reopened; it later reports its (stale) failure.
			<-releaseOldIngest
			ctrl.stopIncarnation(s)
			return
		}
		// The new incarnation's ingest stays alive until its context cancels.
		<-ctx.Done()
	}

	logger := logrus.New()
	logger.SetLevel(logrus.ErrorLevel)
	var err error
	ctrl, err = NewWithOptions(
		context.Background(), config.Config{}, "host", logger,
		WithService(svc), WithOrchestrator(orc),
		WithHeartbeatInterval(10*time.Millisecond),
		WithHeartbeatFailureThreshold(3),
		WithMediaIngest(ingest),
	)
	if err != nil {
		t.Fatalf("NewWithOptions: %v", err)
	}
	t.Cleanup(func() { ctrl.Shutdown() })

	const channel types.ChannelID = 55

	s1, err := ctrl.StartStream(channel)
	if err != nil {
		t.Fatalf("StartStream #1: %v", err)
	}
	waitForInternalLen(t, &ingestMu, &ingestStreams, 1)

	if err := ctrl.StopStream(channel); err != nil {
		t.Fatalf("StopStream #1: %v", err)
	}

	s2, err := ctrl.StartStream(channel)
	if err != nil {
		t.Fatalf("StartStream #2: %v", err)
	}
	if s2.StreamID == s1.StreamID {
		t.Fatalf("restart reused stream id %d", s1.StreamID)
	}
	waitForInternalLen(t, &ingestMu, &ingestStreams, 2)

	// Deliver the stale failure from the old ingest goroutine.
	close(releaseOldIngest)
	time.Sleep(200 * time.Millisecond)

	if s2.Stopped() {
		t.Fatal("new incarnation was stopped by a stale old-ingest failure")
	}
	if _, err := ctrl.GetTracks(channel); err != nil {
		t.Fatalf("new incarnation state missing after stale callback: %v", err)
	}

	ends := svc.endSnapshot()
	if len(ends) != 1 || ends[0] != s1.StreamID {
		t.Fatalf("after stale callback ends=%v, want only [%d]", ends, s1.StreamID)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		orc.mu.Lock()
		hb := orc.heartbeats
		orc.mu.Unlock()
		if hb >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	orc.mu.Lock()
	hb := orc.heartbeats
	orc.mu.Unlock()
	if hb == 0 {
		t.Fatal("new incarnation heartbeat never ran")
	}

	// Normal stop of the current incarnation delivers its own end.
	if err := ctrl.StopStream(channel); err != nil {
		t.Fatalf("StopStream #2: %v", err)
	}
	ends = svc.endSnapshot()
	if len(ends) != 2 || ends[0] != s1.StreamID || ends[1] != s2.StreamID {
		t.Fatalf("final ends=%v, want [%d %d]", ends, s1.StreamID, s2.StreamID)
	}
}

func waitForInternalLen(t *testing.T, mu *sync.Mutex, slice *[]*Stream, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(*slice)
		mu.Unlock()
		if n >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for ingest streams len %d", want)
}
