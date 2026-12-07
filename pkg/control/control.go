package control

import (
	"bytes"
	"context"
	"fmt"
	"image/jpeg"
	"net/http"
	"sync"
	"time"

	"github.com/Glimesh/waveguide/config"
	"github.com/Glimesh/waveguide/pkg/orchestrator"
	"github.com/Glimesh/waveguide/pkg/service"
	"github.com/Glimesh/waveguide/pkg/thumbnail"
	"github.com/Glimesh/waveguide/pkg/types"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

const (
	// defaultHeartbeatInterval is the period between heartbeat reporting rounds.
	defaultHeartbeatInterval = 15 * time.Second
	// defaultHeartbeatFailureThreshold is the number of consecutive failed
	// reporting rounds after which a stream is converged through the normal
	// stop path.
	defaultHeartbeatFailureThreshold = 5
)

// IngestStarter runs the media ingest loop for a stream incarnation. The
// default starter runs Stream.Ingest and converges the channel if the ingest
// loop returns an error.
type IngestStarter func(ctx context.Context, s *Stream)

type Pipe struct {
	Input        string
	Output       string
	Orchestrator string
}

// Option customizes a Control created with NewWithOptions. It is primarily
// used by tests to inject recording fakes and fast heartbeat timing; production
// wiring uses New (or NewWithOptions with the thumbnail decoder factory).
type Option func(*options)

type options struct {
	service               service.Service
	orchestrator          orchestrator.Orchestrator
	heartbeatInterval     time.Duration
	heartbeatFailureLimit int
	thumbnailFactory      thumbnail.Factory
	ingest                IngestStarter
	disableIngest         bool
}

// WithService injects a custom service implementation (e.g. a recording fake).
func WithService(svc service.Service) Option {
	return func(o *options) { o.service = svc }
}

// WithOrchestrator injects a custom orchestrator implementation (e.g. a
// recording fake).
func WithOrchestrator(orc orchestrator.Orchestrator) Option {
	return func(o *options) { o.orchestrator = orc }
}

// WithHeartbeatInterval sets the heartbeat reporting tick interval.
func WithHeartbeatInterval(d time.Duration) Option {
	return func(o *options) { o.heartbeatInterval = d }
}

// WithHeartbeatFailureThreshold sets the number of consecutive failed
// heartbeat rounds that trigger the unified stop convergence.
func WithHeartbeatFailureThreshold(n int) Option {
	return func(o *options) { o.heartbeatFailureLimit = n }
}

// WithThumbnailDecoderFactory wires the H.264 -> image decoder used by the
// thumbnail heartbeat. Production wires the ffmpeg-backed factory from
// pkg/h264/ffmpeg; tests may inject a fake or leave it nil.
func WithThumbnailDecoderFactory(factory thumbnail.Factory) Option {
	return func(o *options) { o.thumbnailFactory = factory }
}

// WithMediaIngest replaces the default media ingest starter.
func WithMediaIngest(starter IngestStarter) Option {
	return func(o *options) { o.ingest = starter }
}

// WithoutMediaIngest disables launching Stream.Ingest for started streams.
// Lifecycle tests use this so StartStream exercises only the control plane
// (external start/stop + heartbeat) without the internal WHEP self-loop.
func WithoutMediaIngest() Option {
	return func(o *options) { o.disableIngest = true }
}

type Control struct {
	ctx context.Context

	service      service.Service
	orchestrator orchestrator.Orchestrator

	// mu protects streams. It must never be held while performing external
	// service/orchestrator calls or waiting on heartbeat goroutines.
	mu      sync.RWMutex
	streams map[types.ChannelID]*Stream

	log     logrus.FieldLogger
	httpMux *http.ServeMux

	heartbeatInterval         time.Duration
	heartbeatFailureThreshold int

	thumbnailFactory thumbnail.Factory
	ingest           IngestStarter

	// shutdownOnce makes Shutdown converge all channels exactly once.
	shutdownOnce sync.Once

	Hostname       string
	HTTPServerType string `mapstructure:"http_server_type"`
	HTTPAddress    string `mapstructure:"http_address"`
	HTTPS          bool
	HTTPSHostname  string `mapstructure:"https_hostname"`
	HTTPSCert      string `mapstructure:"https_cert"`
	HTTPSKey       string `mapstructure:"https_key"`

	// Flag to enable saving video stream to file
	// Currently it's global flag toggled from the config file
	SaveVideo bool `mapstructure:"save_video"`
}

func New(
	ctx context.Context,
	cfg config.Config,
	hostname string,
	logger *logrus.Logger,
) (*Control, error) {
	return NewWithOptions(ctx, cfg, hostname, logger)
}

// NewWithOptions creates a Control, building the configured service and
// orchestrator unless they are supplied through options.
func NewWithOptions(
	ctx context.Context,
	cfg config.Config,
	hostname string,
	logger *logrus.Logger,
	opts ...Option,
) (*Control, error) {
	o := options{
		heartbeatInterval:     defaultHeartbeatInterval,
		heartbeatFailureLimit: defaultHeartbeatFailureThreshold,
	}
	for _, opt := range opts {
		opt(&o)
	}

	svc := o.service
	if svc == nil {
		svc = service.New(cfg, logger)
		if err := svc.Connect(); err != nil {
			return nil, fmt.Errorf("service: %w", err)
		}
	}

	orc := o.orchestrator
	if orc == nil {
		orc = orchestrator.New(cfg, hostname, logger)
		if err := orc.Connect(); err != nil {
			return nil, fmt.Errorf("orchestrator: %w", err)
		}
	}

	httpCfg := cfg.Control

	ctrl := &Control{
		ctx:          ctx,
		service:      svc,
		orchestrator: orc,

		streams: make(map[types.ChannelID]*Stream),
		httpMux: http.NewServeMux(),
		log: logger.WithFields(logrus.Fields{
			"control": "waveguide",
		}),

		heartbeatInterval:         o.heartbeatInterval,
		heartbeatFailureThreshold: o.heartbeatFailureLimit,
		thumbnailFactory:          o.thumbnailFactory,

		Hostname:       hostname,
		HTTPServerType: httpCfg.HTTPServerType,
		HTTPAddress:    httpCfg.Address,
		HTTPSHostname:  httpCfg.HTTPSHostname,
		HTTPSCert:      httpCfg.HTTPSCert,
		HTTPSKey:       httpCfg.HTTPSKey,

		// this should be controlled at a stream level
		SaveVideo: cfg.Control.SaveVideo,
	}

	switch {
	case o.ingest != nil:
		ctrl.ingest = o.ingest
	case !o.disableIngest:
		ctrl.ingest = ctrl.defaultIngestStarter()
	}

	return ctrl, nil
}

// defaultIngestStarter preserves the historical production behavior: run the
// stream's internal ingest loop and converge the channel if it fails. The
// failure is routed through the captured incarnation so a late error from an
// old ingest loop can never stop a newer incarnation of the same channel.
func (ctrl *Control) defaultIngestStarter() IngestStarter {
	return func(ctx context.Context, s *Stream) {
		if err := s.Ingest(ctx); err != nil {
			s.log.Error(err)
			ctrl.stopIncarnation(s)
		}
	}
}

func (ctrl *Control) Context() context.Context {
	// A zero-value Control (for example one assembled directly by a white-box
	// test) has no parent context; use a background one so StartStream's
	// context derivation never panics.
	if ctrl.ctx == nil {
		return context.Background()
	}
	return ctrl.ctx
}

func (ctrl *Control) ContextErr() error {
	return ctrl.Context().Err()
}

// logger returns the configured logger or a default logger for Controls that
// were constructed as zero values.
func (ctrl *Control) logger() logrus.FieldLogger {
	if ctrl.log != nil {
		return ctrl.log
	}
	return logrus.New()
}

// heartbeatIntervalOrDefault normalizes the tick interval for hand-built
// Controls.
func (ctrl *Control) heartbeatIntervalOrDefault() time.Duration {
	if ctrl.heartbeatInterval > 0 {
		return ctrl.heartbeatInterval
	}
	return defaultHeartbeatInterval
}

// heartbeatFailureThresholdOrDefault normalizes the failure threshold.
func (ctrl *Control) heartbeatFailureThresholdOrDefault() int {
	if ctrl.heartbeatFailureThreshold > 0 {
		return ctrl.heartbeatFailureThreshold
	}
	return defaultHeartbeatFailureThreshold
}

// Shutdown converges every currently active channel and blocks until all
// convergences have completed. It is safe to call alongside concurrent
// StopStream calls: per-stream single-flight coordination guarantees each
// channel produces exactly one service and one orchestrator end notification.
func (ctrl *Control) Shutdown() {
	ctrl.shutdownOnce.Do(func() {
		ids := ctrl.activeChannelIDs()
		ctrl.logger().WithField("channels", len(ids)).Info("Shutting down all active streams")

		for _, id := range ids {
			if err := ctrl.StopStream(id); err != nil {
				ctrl.logger().WithField("channel_id", id).Error(err)
			}
		}
	})
}

func (ctrl *Control) activeChannelIDs() []types.ChannelID {
	ctrl.mu.RLock()
	defer ctrl.mu.RUnlock()

	ids := make([]types.ChannelID, 0, len(ctrl.streams))
	for id := range ctrl.streams {
		ids = append(ids, id)
	}
	return ids
}

func (ctrl *Control) GetTracks(channelID types.ChannelID) ([]StreamTrack, error) {
	stream, err := ctrl.getStream(channelID)
	if err != nil {
		return nil, err
	}

	return stream.Tracks(), nil
}

func (ctrl *Control) GetHmacKey(channelID types.ChannelID) (string, error) {
	actualKey, err := ctrl.service.GetHmacKey(channelID)
	if err != nil {
		return "", err
	}

	return string(actualKey), nil
}

func (ctrl *Control) Authenticate(channelID types.ChannelID, streamKey types.StreamKey) error {
	actualKey, err := ctrl.service.GetHmacKey(channelID)
	if err != nil {
		return err
	}
	if string(streamKey) != string(actualKey) {
		return errors.New("incorrect stream key")
	}

	return nil
}

// StartStream registers a fresh stream incarnation for the channel and
// announces it to service and orchestrator. A channel whose previous
// incarnation has fully converged can be started again; the new Stream carries
// a fresh StreamID and fresh heartbeat state.
func (ctrl *Control) StartStream(channelID types.ChannelID) (*Stream, error) {
	ctx, cancel := context.WithCancel(ctrl.Context())

	ctrl.mu.Lock()
	if ctrl.streams == nil {
		ctrl.streams = make(map[types.ChannelID]*Stream)
	}
	if _, exists := ctrl.streams[channelID]; exists {
		ctrl.mu.Unlock()
		cancel()
		return nil, errors.New("stream already exists in stream manager state")
	}

	stream := newStream(
		channelID,
		0, // StreamID is assigned by the service below
		ctx,
		cancel,
		ctrl.logger().WithField("channel_id", channelID),
		ctrl.HTTPServerURL()+"/whep/endpoint/"+channelID.String(),
		ctrl.SaveVideo,
	)
	ctrl.streams[channelID] = stream
	ctrl.mu.Unlock()

	ctrl.logger().Infof("Starting stream for %s", channelID)

	streamID, err := ctrl.service.StartStream(channelID)
	if err != nil {
		ctrl.logger().WithError(err).Error("service StartStream failed")
		// The service never accepted this incarnation: cancel local resources
		// and drop the map entry without sending an end notification.
		stream.Stop()
		ctrl.removeStream(stream)
		return nil, err
	}
	stream.StreamID = streamID

	if err := ctrl.orchestrator.StartStream(stream.ChannelID, stream.StreamID); err != nil {
		ctrl.logger().WithError(err).Error("orchestrator StartStream failed")
		// The service start succeeded, so route through the unified
		// convergence path which sends the single EndStream notification and
		// removes the state.
		_ = ctrl.StopStream(channelID)
		return nil, err
	}

	ctrl.startHeartbeat(stream)

	if ctrl.ingest != nil {
		go ctrl.ingest(ctx, stream)
	}

	return stream, nil
}

// StopStream converges the channel's current stream incarnation to a fully
// stopped state.
//
// Guarantees:
//   - Idempotent: repeated calls (including concurrent calls) for the same
//     channel block until the single convergence finishes and return nil.
//     A channel that is already gone also returns nil.
//   - Exactly-once external end notifications per incarnation:
//     service.EndStream and orchestrator.StopStream are each called at most
//     once, even under concurrent stops or when an end call errors.
//   - No reports after completion: the heartbeat goroutine (including any
//     round already in flight) is joined before the end notifications are
//     sent, and the map entry is removed afterwards.
func (ctrl *Control) StopStream(channelID types.ChannelID) error {
	stream := ctrl.getStreamPtr(channelID)
	if stream == nil {
		// Already converged / never started: repeat stops are successful
		// no-ops.
		return nil
	}

	ctrl.stopIncarnation(stream)
	return nil
}

// stopIncarnation runs the single convergence for a specific stream
// incarnation. Background goroutines that belong to an incarnation (heartbeat
// failure, ingest failure) use this with their captured Stream so a stale
// callback after a stop/restart can only converge its own (already settled)
// incarnation and never the newer one.
func (ctrl *Control) stopIncarnation(stream *Stream) {
	stream.convergeOnce.Do(func() {
		ctrl.convergeStream(stream)
	})
}

// convergeStream performs the single convergence for one stream incarnation.
// It runs exactly once per Stream (guarded by Stream.convergeOnce).
func (ctrl *Control) convergeStream(stream *Stream) {
	channelID := stream.ChannelID

	// 1. Local stop: cancel the stream context and close the heartbeat stop
	//    signal. This is idempotent.
	stream.Stop()

	// 2. Wait for the heartbeat goroutine to exit, including a reporting
	//    round that is currently blocked in an external call. Once this
	//    returns, no metadata/thumbnail/orchestrator report for this
	//    incarnation can still be running or be emitted afterwards.
	stream.heartbeatWG.Wait()

	// 3. Send the terminal notifications exactly once. They are sent only
	//    after the heartbeat has quiesced, so ordering is
	//    reports... -> EndStream(service) -> StopStream(orchestrator).
	//    Errors are logged but do not abort convergence: retrying would risk
	//    duplicate end notifications, and the local channel state must still
	//    be released so the channel can be reopened.
	if err := ctrl.service.EndStream(stream.StreamID); err != nil {
		stream.log.WithError(err).Error("service EndStream failed during stream convergence")
	}
	if err := ctrl.orchestrator.StopStream(stream.ChannelID, stream.StreamID); err != nil {
		stream.log.WithError(err).Error("orchestrator StopStream failed during stream convergence")
	}

	// 4. Remove the incarnation from the state map. Only delete the entry if
	//    it still points at this incarnation; a racing restart may already
	//    have registered a newer Stream for the same channel ID.
	if err := ctrl.removeStream(stream); err != nil {
		stream.log.WithError(err).Debug("stream state removal")
	}

	stream.log.Infof("stream convergence complete for channel %s stream %s", channelID, stream.StreamID)
}

var (
	ErrHeartbeatThumbnail             = errors.New("error sending thumbnail")
	ErrHeartbeatSendMetadata          = errors.New("error sending metadata")
	ErrHeartbeatOrchestratorHeartbeat = errors.New("error sending orchestrator heartbeat")
)

func (ctrl *Control) startHeartbeat(stream *Stream) {
	stream.heartbeatWG.Add(1)
	go ctrl.runHeartbeat(stream)
}

// runHeartbeat is the per-incarnation periodic reporting loop. It exits
// promptly when the stream stop signal is closed or its context is canceled.
func (ctrl *Control) runHeartbeat(stream *Stream) {
	defer stream.heartbeatWG.Done()

	interval := ctrl.heartbeatIntervalOrDefault()
	threshold := ctrl.heartbeatFailureThresholdOrDefault()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	consecutiveFailures := 0

	for {
		select {
		case <-stream.stopSignal:
			return
		case <-stream.ctx.Done():
			return
		case <-ticker.C:
		}

		if ctrl.runHeartbeatRound(stream) {
			consecutiveFailures++
			if consecutiveFailures >= threshold {
				stream.log.Warnf(
					"Stopping stream due to %d consecutive heartbeat failures (threshold %d)",
					consecutiveFailures, threshold,
				)

				// Heartbeat failures must take the exact same convergence path
				// as a normal stop (external end notifications + state removal).
				// Trigger it from a separate goroutine: this loop is tracked by
				// heartbeatWG and convergence waits on that WaitGroup, so
				// converging inline would wait for itself and deadlock. The
				// captured incarnation is used so the trigger can never target
				// a newer stream that reopened the same channel.
				go ctrl.stopIncarnation(stream)
				return
			}
			continue
		}

		// A fully successful round resets the consecutive-failure counter.
		consecutiveFailures = 0
	}
}

// runHeartbeatRound executes one thumbnail + metadata + orchestrator heartbeat
// round against the captured incarnation. It returns true if any report failed.
func (ctrl *Control) runHeartbeatRound(stream *Stream) bool {
	hasErrors := false

	if err := ctrl.sendThumbnail(stream); err != nil {
		stream.log.Error(errors.Wrap(err, ErrHeartbeatThumbnail.Error()))
		hasErrors = true
	}

	if err := ctrl.sendMetadata(stream); err != nil {
		stream.log.Error(errors.Wrap(err, ErrHeartbeatSendMetadata.Error()))
		hasErrors = true
	}

	if err := ctrl.orchestrator.Heartbeat(stream.ChannelID); err != nil {
		stream.log.Error(errors.Wrap(err, ErrHeartbeatOrchestratorHeartbeat.Error()))
		hasErrors = true
	}

	return hasErrors
}

func (ctrl *Control) sendMetadata(stream *Stream) error {
	metadata := stream.BuildMetadata(ctrl.Hostname)
	return ctrl.service.UpdateStreamMetadata(stream.StreamID, metadata)
}

func (ctrl *Control) sendThumbnail(stream *Stream) (err error) {
	// signal the stream thumbnailer to get me some thumbnails
	select {
	case stream.requestThumbnail <- struct{}{}:
	default:
	}

	ctrl.logger().Debug("thumbnail requested")

	var data []byte
	// Since stream.lastThumbnail is a buffered chan, let's read all values to get the newest
	for len(stream.lastThumbnail) > 0 {
		data = <-stream.lastThumbnail
	}

	if len(data) == 0 {
		return nil
	}

	// Without a decoder wired (e.g. the pure-Go lifecycle tests or a minimal
	// deployment) there is nothing to decode; skip the thumbnail round rather
	// than treating the absence of a native decoder as a heartbeat failure.
	if ctrl.thumbnailFactory == nil {
		return nil
	}

	decoder, err := ctrl.thumbnailFactory()
	if err != nil {
		return err
	}
	defer decoder.Close()

	img, err := decoder.Decode(data)
	if err != nil {
		return err
	}
	if img == nil {
		ctrl.logger().WithField("channel_id", stream.ChannelID).Debug("img is nil")
		return nil
	}

	buff := new(bytes.Buffer)
	err = jpeg.Encode(buff, img, &jpeg.Options{
		Quality: 75,
	})
	if err != nil {
		return err
	}

	err = ctrl.service.SendJpegPreviewImage(stream.StreamID, buff.Bytes())
	if err != nil {
		return err
	}

	ctrl.logger().WithField("channel_id", stream.ChannelID).Debug("Got screenshot!")

	// Also update our metadata geometry.
	stream.SetVideoSize(img.Bounds().Dx(), img.Bounds().Dy())

	return nil
}

var errStreamRemoved = errors.New("stream does not exist in state")

func (ctrl *Control) getStreamPtr(id types.ChannelID) *Stream {
	ctrl.mu.RLock()
	defer ctrl.mu.RUnlock()
	return ctrl.streams[id]
}

func (ctrl *Control) getStream(id types.ChannelID) (*Stream, error) {
	stream := ctrl.getStreamPtr(id)
	if stream == nil {
		return nil, errStreamRemoved
	}
	return stream, nil
}

// removeStream deletes the given incarnation from the state map when it is
// still the current entry for its channel.
func (ctrl *Control) removeStream(stream *Stream) error {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()

	current, exists := ctrl.streams[stream.ChannelID]
	if !exists || current != stream {
		return errors.New("RemoveStream stream does not exist in state")
	}

	delete(ctrl.streams, stream.ChannelID)
	return nil
}

func nowUnix() int64 {
	return time.Now().Unix()
}
