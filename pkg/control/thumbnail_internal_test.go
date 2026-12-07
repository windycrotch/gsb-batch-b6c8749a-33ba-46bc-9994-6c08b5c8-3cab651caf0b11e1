package control

import (
	"context"
	"errors"
	"image"
	"testing"
	"time"

	"github.com/Glimesh/waveguide/pkg/thumbnail"
	"github.com/Glimesh/waveguide/pkg/types"
	"github.com/sirupsen/logrus"
)

// lcThumbService is a minimal service.Service that only instruments
// SendJpegPreviewImage; the thumbnail round under test never calls the other
// methods.
type lcThumbService struct {
	sendJPEG func(streamID types.StreamID, img []byte) error
}

func (s *lcThumbService) SetLogger(logrus.FieldLogger) {}
func (s *lcThumbService) Name() string                 { return "lc-thumb-service" }
func (s *lcThumbService) Connect() error               { return nil }
func (s *lcThumbService) GetHmacKey(types.ChannelID) ([]byte, error) {
	return nil, nil
}
func (s *lcThumbService) StartStream(types.ChannelID) (types.StreamID, error) {
	return 0, nil
}
func (s *lcThumbService) EndStream(types.StreamID) error { return nil }
func (s *lcThumbService) UpdateStreamMetadata(types.StreamID, types.StreamMetadata) error {
	return nil
}
func (s *lcThumbService) SendJpegPreviewImage(streamID types.StreamID, img []byte) error {
	if s.sendJPEG != nil {
		return s.sendJPEG(streamID, img)
	}
	return nil
}

type lcIntFakeDecoder struct {
	img image.Image
}

func (d *lcIntFakeDecoder) Decode(_ []byte) (image.Image, error) { return d.img, nil }
func (d *lcIntFakeDecoder) Close()                               {}

func TestLCInternal_ThumbnailRoundUsesFactoryAndStreamID(t *testing.T) {
	sent := make(chan struct{}, 1)
	var gotID types.StreamID
	var jpegLen int

	svc := &lcThumbService{sendJPEG: func(id types.StreamID, img []byte) error {
		gotID = id
		jpegLen = len(img)
		select {
		case sent <- struct{}{}:
		default:
		}
		return nil
	}}

	ctrl := &Control{
		log:     logrus.New(),
		service: svc,
		thumbnailFactory: func() (thumbnail.Decoder, error) {
			return &lcIntFakeDecoder{img: image.NewRGBA(image.Rect(0, 0, 4, 2))}, nil
		},
	}

	s := newStream(5, 99, context.Background(), func() {}, logrus.New(), "http://example/whep/endpoint/5", false)
	s.lastThumbnail <- []byte{0x00, 0x00, 0x00, 0x01}

	if err := ctrl.sendThumbnail(s); err != nil {
		t.Fatalf("sendThumbnail returned error: %v", err)
	}

	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("thumbnail JPEG was not sent to service")
	}
	if gotID != 99 {
		t.Fatalf("JPEG sent for stream ID %d, want 99", gotID)
	}
	if jpegLen == 0 {
		t.Fatal("expected non-empty JPEG payload")
	}
	if s.videoWidth != 4 || s.videoHeight != 2 {
		t.Fatalf("geometry updated to %dx%d, want 4x2", s.videoWidth, s.videoHeight)
	}
}

func TestLCInternal_ThumbnailWithoutFactorySkipsDecode(t *testing.T) {
	svc := &lcThumbService{sendJPEG: func(types.StreamID, []byte) error {
		t.Fatal("SendJpegPreviewImage must not be called without a decoder wired")
		return nil
	}}
	ctrl := &Control{
		log:              logrus.New(),
		service:          svc,
		thumbnailFactory: nil,
	}
	s := newStream(6, 7, context.Background(), func() {}, logrus.New(), "http://example/whep/endpoint/6", false)
	s.lastThumbnail <- []byte{1, 2, 3}

	if err := ctrl.sendThumbnail(s); err != nil {
		t.Fatalf("sendThumbnail without factory should succeed: %v", err)
	}
}

func TestLCInternal_ThumbnailFactoryErrorPropagates(t *testing.T) {
	wantErr := errors.New("factory boom")
	ctrl := &Control{
		log:     logrus.New(),
		service: &lcThumbService{},
		thumbnailFactory: func() (thumbnail.Decoder, error) {
			return nil, wantErr
		},
	}
	s := newStream(7, 8, context.Background(), func() {}, logrus.New(), "http://example/whep/endpoint/7", false)
	s.lastThumbnail <- []byte{1, 2, 3}

	if err := ctrl.sendThumbnail(s); !errors.Is(err, wantErr) {
		t.Fatalf("expected factory error %v, got %v", wantErr, err)
	}
}
