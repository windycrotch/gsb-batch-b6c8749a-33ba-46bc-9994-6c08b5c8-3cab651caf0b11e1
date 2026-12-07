// Package thumbnail defines the decoder seam that the control layer uses to
// turn collected H.264 keyframes into JPEG preview images.
//
// The concrete implementation backed by ffmpeg lives in
// github.com/Glimesh/waveguide/pkg/h264/ffmpeg so that packages responsible for
// the stream lifecycle (pkg/control and its tests) stay buildable with a pure
// Go toolchain and do not require pkg-config / ffmpeg development headers.
package thumbnail

import "image"

// Decoder decodes a single H.264 keyframe NALU payload into an image.
type Decoder interface {
	// Decode decodes one encoded frame. A nil image with a nil error means
	// that no decodable frame was available yet.
	Decode(data []byte) (image.Image, error)
	// Close releases any native resources held by the decoder.
	Close()
}

// Factory constructs a fresh Decoder. A factory is invoked per thumbnail
// round that actually has frame data to decode.
type Factory func() (Decoder, error)
