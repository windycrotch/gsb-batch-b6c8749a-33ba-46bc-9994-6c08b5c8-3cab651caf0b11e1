package control

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/Glimesh/waveguide/pkg/keyframer"
	"github.com/Glimesh/waveguide/pkg/types"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v3"
	"github.com/sirupsen/logrus"
)

type StreamTrack struct {
	Type  webrtc.RTPCodecType
	Codec string
	Track webrtc.TrackLocal
}

// Stream is one incarnation of a channel's live broadcast.
//
// A channel ID can be started and stopped repeatedly over its lifetime; every
// StartStream creates a brand new Stream value with its own StreamID, context,
// stop signal and heartbeat coordination. The lifecycle fields below are
// per-incarnation, so a stopped incarnation can never leave a stop marker or
// heartbeat state that a later restart could inherit.
type Stream struct {
	log logrus.FieldLogger

	// ctx is derived from the control context and canceled when this
	// incarnation is stopped.
	ctx    context.Context
	cancel context.CancelFunc

	// stopSignal is closed once when the local stream should stop. Heartbeat
	// and other loops select on it for prompt, non-blocking shutdown. Closing
	// a channel is broadcast-safe and never blocks (unlike sending into a
	// buffered channel with a pending signal).
	stopSignal chan struct{}
	stopOnce   sync.Once

	// convergeOnce ensures the control-plane convergence for this incarnation
	// (waiting for the heartbeat round, sending the single end notifications
	// to service/orchestrator and removing the map entry) runs exactly once
	// no matter how many goroutines call StopStream concurrently or repeatedly.
	convergeOnce sync.Once

	// heartbeatWG tracks the heartbeat goroutine of this incarnation.
	// Convergence waits on it so that an in-flight reporting round has fully
	// finished before the external end-of-stream notifications are sent.
	heartbeatWG sync.WaitGroup

	// stopped is the lock-free read side of the local stop flag consulted by
	// media callbacks (OnAudio/OnVideo loops).
	stopped atomic.Bool

	// tracksMu guards tracks. AddTrack is called while a stream is being set
	// up; GetTracks is called by the WHEP endpoint once viewers negotiate.
	tracksMu sync.RWMutex
	tracks   []StreamTrack

	// metaMu guards the mutable metadata counters and codec/geometry values
	// that input goroutines update while the heartbeat reads them.
	metaMu sync.RWMutex

	// authenticated is set after the stream has successfully authed with a remote service
	authenticated bool

	whepURI string

	saveVideo   bool
	videoWriter FileWriter

	// mediaStarted is set after media bytes have come in from the client
	mediaStarted bool
	hasSomeAudio bool
	hasSomeVideo bool

	kf            *keyframer.Keyframer
	rtpIngest     chan *rtp.Packet
	lastThumbnail chan []byte
	// channel used to signal thumbnailer to stop
	stopThumbnailer   chan struct{}
	requestThumbnail  chan struct{}
	thumbnailReceiver chan *rtp.Packet

	videoWriterChan chan *rtp.Packet

	ChannelID types.ChannelID
	StreamID  types.StreamID
	StreamKey types.StreamKey

	// Raw Metadata
	startTime           int64
	lastTime            int64 // Last time the metadata collector ran
	audioBps            int
	videoBps            int
	totalAudioPackets   int
	totalVideoPackets   int
	lastAudioPackets    int
	lastVideoPackets    int
	clientVendorName    string
	clientVendorVersion string
	videoCodec          string
	audioCodec          string
	videoHeight         int
	videoWidth          int
}

// newStream constructs a fully wired stream incarnation.
func newStream(
	channelID types.ChannelID,
	streamID types.StreamID,
	ctx context.Context,
	cancel context.CancelFunc,
	log logrus.FieldLogger,
	whepURI string,
	saveVideo bool,
) *Stream {
	s := &Stream{
		ChannelID: channelID,
		StreamID:  streamID,

		log:     log,
		whepURI: whepURI,

		ctx:               ctx,
		cancel:            cancel,
		stopSignal:        make(chan struct{}),
		authenticated:     true,
		kf:                keyframer.New(),
		rtpIngest:         make(chan *rtp.Packet),
		stopThumbnailer:   make(chan struct{}, 1),
		thumbnailReceiver: make(chan *rtp.Packet, 50),
		requestThumbnail:  make(chan struct{}, 1),

		lastThumbnail: make(chan []byte, 1),

		startTime: nowUnix(),
	}

	if saveVideo {
		s.saveVideo = true
		s.videoWriterChan = make(chan *rtp.Packet, 100) // not sure what the buffer size here should be
	}

	return s
}

func (s *Stream) AddTrack(track webrtc.TrackLocal, codec string) error {
	// TODO: Needs better support for tracks with different codecs
	if track.Kind() == webrtc.RTPCodecTypeAudio {
		s.metaMu.Lock()
		s.hasSomeAudio = true
		s.audioCodec = codec
		s.metaMu.Unlock()
	} else if track.Kind() == webrtc.RTPCodecTypeVideo {
		s.metaMu.Lock()
		s.hasSomeVideo = true
		s.videoCodec = codec
		s.metaMu.Unlock()
	} else {
		return errors.New("unexpected track kind")
	}

	s.tracksMu.Lock()
	s.tracks = append(s.tracks, StreamTrack{
		Type:  track.Kind(),
		Track: track,
		Codec: codec,
	})
	s.tracksMu.Unlock()

	return nil
}

// Tracks returns a copy of the stream's registered tracks.
func (s *Stream) Tracks() []StreamTrack {
	s.tracksMu.RLock()
	defer s.tracksMu.RUnlock()

	out := make([]StreamTrack, len(s.tracks))
	copy(out, s.tracks)
	return out
}

func (s *Stream) ReportMetadata(metadatas ...Metadata) error {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	for _, metadata := range metadatas {
		metadata(s)
	}

	return nil
}

// SetVideoSize records the decoded thumbnail geometry.
func (s *Stream) SetVideoSize(width, height int) {
	s.metaMu.Lock()
	s.videoWidth = width
	s.videoHeight = height
	s.metaMu.Unlock()
}

// BuildMetadata produces the external metadata payload for this incarnation,
// updating the collector timestamp under the metadata lock.
func (s *Stream) BuildMetadata(ingestServer string) types.StreamMetadata {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	now := nowUnix()
	s.lastTime = now

	return types.StreamMetadata{
		AudioCodec:        s.audioCodec,
		IngestServer:      ingestServer,
		IngestViewers:     0,
		LostPackets:       0, // Don't exist
		NackPackets:       0, // Don't exist
		RecvPackets:       s.totalAudioPackets + s.totalVideoPackets,
		SourceBitrate:     0, // Likely just need to calculate the bytes between two 5s snapshots?
		SourcePing:        0, // Not accessible unless we ping them manually
		StreamTimeSeconds: int(s.lastTime - s.startTime),
		VendorName:        s.clientVendorName,
		VendorVersion:     s.clientVendorVersion,
		VideoCodec:        s.videoCodec,
		VideoHeight:       s.videoHeight,
		VideoWidth:        s.videoWidth,
	}
}

// Stop signals the local stream incarnation to stop: it closes the stop
// signal (unblocking heartbeat/thumbnail loops), cancels the stream context
// and flips the stopped flag. It is idempotent and safe for concurrent use.
//
// Control.StopStream is the entry point that additionally runs the full
// convergence (heartbeat join, external end notifications and state removal).
func (s *Stream) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopSignal)
		if s.cancel != nil {
			s.cancel()
		}
		s.stopped.Store(true)
	})
}

// StopSignal returns a channel that is closed when Stop is called.
func (s *Stream) StopSignal() <-chan struct{} {
	return s.stopSignal
}

func (s *Stream) Stopped() bool {
	return s.stopped.Load()
}
