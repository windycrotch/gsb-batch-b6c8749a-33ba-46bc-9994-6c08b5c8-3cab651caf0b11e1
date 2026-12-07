package gateway

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const bandwidthWriteChunk = 32 << 10

type bandwidthReservation struct {
	mu       sync.Mutex
	next     time.Time
	lastSeen time.Time
}

type bandwidthLimiter struct {
	mu             sync.Mutex
	bytesPerSecond atomic.Int64
	clients        map[string]*bandwidthReservation
	lastCleanup    time.Time
	// changed is closed and replaced on every SetLimit so callers sleeping in
	// Wait wake up and re-evaluate against the new rate instead of holding a
	// stale queued delay (notably after a limit is raised or removed).
	changed chan struct{}
}

func newBandwidthLimiter(bytesPerSecond int64) *bandwidthLimiter {
	limiter := &bandwidthLimiter{
		clients: make(map[string]*bandwidthReservation),
		changed: make(chan struct{}),
	}
	limiter.bytesPerSecond.Store(max(0, bytesPerSecond))
	return limiter
}

func (l *bandwidthLimiter) Limit() int64 {
	if l == nil {
		return 0
	}
	return l.bytesPerSecond.Load()
}

func (l *bandwidthLimiter) SetLimit(bytesPerSecond int64) {
	if l == nil {
		return
	}
	next := max(0, bytesPerSecond)
	prev := l.bytesPerSecond.Swap(next)
	// A raised or removed cap invalidates queued delays, so let every in-flight
	// writer proceed immediately. Lowering the cap deliberately does NOT broadcast:
	// bytes already scheduled drain at their old pace, and a write that is still
	// queued under the old higher rate must not be accelerated by the change.
	relaxed := next == 0 || (prev > 0 && next > prev)
	l.mu.Lock()
	if relaxed {
		now := time.Now()
		for _, reservation := range l.clients {
			reservation.mu.Lock()
			if reservation.next.After(now) {
				reservation.next = now
			}
			reservation.mu.Unlock()
		}
		close(l.changed)
		l.changed = make(chan struct{})
	}
	l.mu.Unlock()
}

func (l *bandwidthLimiter) changedChannel() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.changed
}

func (l *bandwidthLimiter) Wait(ctx context.Context, client string, size int) error {
	if l == nil || client == "" || size <= 0 {
		return nil
	}
	rate := l.bytesPerSecond.Load()
	if rate <= 0 {
		return nil
	}
	// Capture the change signal before scheduling the delay. If SetLimit closes
	// the channel after this point Wait wakes immediately; if it already completed
	// a raise or uncap, the reservation was clamped to now and delay is zero.
	changed := l.changedChannel()
	now := time.Now()
	reservation := l.client(client, now)
	reservation.mu.Lock()
	rate = l.bytesPerSecond.Load()
	if rate <= 0 {
		reservation.mu.Unlock()
		return nil
	}
	now = time.Now()
	start := now
	if reservation.next.After(start) {
		start = reservation.next
	}
	delay := start.Sub(now)
	reservation.next = start.Add(bandwidthDuration(size, rate))
	reservation.lastSeen = now
	reservation.mu.Unlock()
	if delay <= 0 {
		return nil
	}
	// Watch for a limit change while queued so raising or uncapping the bandwidth
	// lets waiting writers proceed without sleeping out the stale delay computed
	// under the old rate.
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-changed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *bandwidthLimiter) reserve(client string, size int, now time.Time) time.Duration {
	if l == nil || client == "" || size <= 0 {
		return 0
	}
	rate := l.bytesPerSecond.Load()
	if rate <= 0 {
		return 0
	}
	reservation := l.client(client, now)
	reservation.mu.Lock()
	defer reservation.mu.Unlock()
	rate = l.bytesPerSecond.Load()
	if rate <= 0 {
		return 0
	}
	start := now
	if reservation.next.After(start) {
		start = reservation.next
	}
	reservation.next = start.Add(bandwidthDuration(size, rate))
	reservation.lastSeen = now
	return start.Sub(now)
}

func bandwidthDuration(size int, bytesPerSecond int64) time.Duration {
	if bytesPerSecond <= 0 {
		return 0
	}
	return time.Duration(float64(size) / float64(bytesPerSecond) * float64(time.Second))
}

func (l *bandwidthLimiter) client(client string, now time.Time) *bandwidthReservation {
	l.mu.Lock()
	defer l.mu.Unlock()
	reservation := l.clients[client]
	if reservation == nil {
		reservation = &bandwidthReservation{lastSeen: now}
		l.clients[client] = reservation
	}
	if l.lastCleanup.IsZero() || now.Sub(l.lastCleanup) >= time.Minute {
		l.cleanup(now, reservation)
	}
	return reservation
}

func (l *bandwidthLimiter) cleanup(now time.Time, preserve *bandwidthReservation) {
	cutoff := now.Add(-10 * time.Minute)
	for client, reservation := range l.clients {
		if reservation == preserve {
			continue
		}
		reservation.mu.Lock()
		if reservation.lastSeen.Before(cutoff) && !reservation.next.After(now) {
			delete(l.clients, client)
		}
		reservation.mu.Unlock()
	}
	l.lastCleanup = now
}

func writeWithBandwidthLimit(ctx context.Context, limiter *bandwidthLimiter, client string, data []byte, write func([]byte) (int, error)) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	writtenTotal := 0
	for len(data) > 0 {
		chunkSize := min(len(data), bandwidthWriteChunk)
		chunk := data[:chunkSize]
		if err := limiter.Wait(ctx, client, len(chunk)); err != nil {
			return writtenTotal, err
		}
		written, err := write(chunk)
		writtenTotal += written
		if err != nil {
			return writtenTotal, err
		}
		if written != len(chunk) {
			return writtenTotal, io.ErrShortWrite
		}
		data = data[chunkSize:]
	}
	return writtenTotal, nil
}
