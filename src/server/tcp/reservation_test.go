package tcp

/**
 * reservation_test.go - white-box tests for the slot reservation lifecycle
 * between backend election and dial completion, and for the scheduler drain
 * gate that stops new reservations after shutdown begins.
 *
 * These tests drive the real Scheduler actor through the real tcp.Server
 * construction/startup path but call TakeBackend directly, so the
 * election+reservation serialization is exercised deterministically without
 * relying on loopback dial timing. End-to-end socket scenarios live in the
 * root module's test/tcp_drain_test.go.
 */

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/server/scheduler"
)

var tcpTestNameSeq atomic.Uint64

type tcpReservationContext struct{}

func (tcpReservationContext) String() string { return "tcp-reservation-test" }
func (tcpReservationContext) Ip() net.IP     { return net.IPv4(127, 0, 0, 1) }
func (tcpReservationContext) Port() int      { return 43210 }
func (tcpReservationContext) Sni() string    { return "" }

func tcpTestStr(s string) *string { return &s }
func tcpTestInt(i int) *int       { return &i }

func tcpWait(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

func newReservationTestServer(t *testing.T, staticLine, drain string) *Server {
	t.Helper()

	cfg := config.Server{
		Bind:     "127.0.0.1:0",
		Protocol: "tcp",
		Balance:  "roundrobin",
		ConnectionOptions: config.ConnectionOptions{
			MaxConnections:           tcpTestInt(0),
			ClientIdleTimeout:        tcpTestStr("0"),
			BackendIdleTimeout:       tcpTestStr("0"),
			BackendConnectionTimeout: tcpTestStr("0"),
			DrainTimeout:             tcpTestStr(drain),
		},
		Discovery: &config.DiscoveryConfig{
			Kind:                  "static",
			Interval:              "0",
			Timeout:               "0",
			StaticDiscoveryConfig: &config.StaticDiscoveryConfig{StaticList: []string{staticLine}},
		},
		Healthcheck: &config.HealthcheckConfig{
			Kind:     "none",
			Interval: "0",
			Timeout:  "0",
			Fails:    1,
			Passes:   1,
		},
	}

	name := fmt.Sprintf("tcp-resv-%d", tcpTestNameSeq.Add(1))
	srv, err := New(name, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { srv.Stop() })

	tcpWait(t, 5*time.Second, "backend discovered", func() bool {
		return len(srv.Backends()) == 1
	})
	return srv
}

// TestReservationConcurrentElectionsCapped exercises the exact race from
// H1: N concurrent elections against a backend with max_connections=2 must
// produce exactly 2 reservations; the rest fail with the all-full error.
// Releasing a reservation makes the slot electable again.
func TestReservationConcurrentElectionsCapped(t *testing.T) {
	// Address is unreachable but no dial happens in this test.
	srv := newReservationTestServer(t, "127.0.0.1:1 max_connections=2", "0")
	ctx := tcpReservationContext{}

	const n = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	var reserved []*core.Backend
	errs := make(chan error, n)

	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			b, err := srv.scheduler.TakeBackend(ctx)
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			reserved = append(reserved, b)
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	successCount := len(reserved)
	errorCount := 0
	for err := range errs {
		errorCount++
		if err == nil {
			t.Fatal("unexpected nil error in error channel")
		}
	}

	if successCount != 2 {
		t.Fatalf("successful reservations = %d, want exactly 2", successCount)
	}
	if errorCount != n-2 {
		t.Fatalf("failed elections = %d, want %d", errorCount, n-2)
	}

	// The scheduler must report exactly two held reservations.
	tcpWait(t, time.Second, "reserved count == 2", func() bool {
		bs := srv.Backends()
		return len(bs) == 1 && bs[0].Stats.ReservedConnections == 2 && bs[0].Stats.ActiveConnections == 0
	})

	// Release both reservations (simulating dial failure / abort).
	for _, b := range reserved {
		srv.scheduler.ReleaseReservation(*b)
	}
	tcpWait(t, 2*time.Second, "reserved count back to 0 after release", func() bool {
		bs := srv.Backends()
		return len(bs) == 1 && bs[0].Stats.ReservedConnections == 0
	})

	// A new election must succeed again: released slots are reusable.
	b, err := srv.scheduler.TakeBackend(ctx)
	if err != nil {
		t.Fatalf("election after reservation release failed: %v", err)
	}
	if b.Stats.ReservedConnections != 1 {
		t.Fatalf("expected new reservation, got stats %+v", b.Stats)
	}
	srv.scheduler.ReleaseReservation(*b)
}

// TestSchedulerDrainGateRejectsNewElections verifies the coordination rule:
// after draining begins, even an unlimited backend refuses new elections
// with scheduler.ErrDraining; existing reservations are untouched.
func TestSchedulerDrainGateRejectsNewElections(t *testing.T) {
	srv := newReservationTestServer(t, "127.0.0.1:1 max_connections=0", "0")
	ctx := tcpReservationContext{}

	// Before drain the unlimited backend is electable.
	if _, err := srv.scheduler.TakeBackend(ctx); err != nil {
		t.Fatalf("election before drain failed: %v", err)
	}
	// Release the test reservation so accounting stays clean.
	bs := srv.Backends()
	srv.scheduler.ReleaseReservation(bs[0])

	srv.scheduler.BeginDrain()
	if !srv.scheduler.Draining() {
		t.Fatal("scheduler should report draining")
	}

	_, err := srv.scheduler.TakeBackend(ctx)
	if !errors.Is(err, scheduler.ErrDraining) {
		t.Fatalf("expected scheduler.ErrDraining after BeginDrain, got %v", err)
	}
}

// TestStopOnIdleServerWithGraceReturnsPromptly verifies the drain state
// machine does not wait for the full grace when there are no sessions, and
// that Stop is idempotent.
func TestStopOnIdleServerWithGraceReturnsPromptly(t *testing.T) {
	srv := newReservationTestServer(t, "127.0.0.1:1", "5s")

	done := make(chan struct{})
	go func() {
		srv.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop on idle server with 5s grace did not return promptly")
	}

	// Repeated/concurrent Stop calls must not panic or block.
	srv.Stop()
	srv.Stop()
}
