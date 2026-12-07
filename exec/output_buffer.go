package exec

import (
	"bytes"
	"sync"
)

// outputBuffer is a goroutine-safe io.Writer used to capture a command's
// stream output. os/exec writes to the writers from its own copying goroutines
// once Wait is in flight, so writes must be synchronised with reads.
type outputBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func newOutputBuffer() *outputBuffer {
	return &outputBuffer{}
}

func (b *outputBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Bytes returns a snapshot of everything written so far.
func (b *outputBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}

// String returns a snapshot of everything written so far.
func (b *outputBuffer) String() string {
	return string(b.Bytes())
}
