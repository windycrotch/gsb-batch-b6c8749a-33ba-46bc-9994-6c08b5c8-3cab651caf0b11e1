package middleware_test

/**
 * maxconnections_reservation_test.go - verifies that the max_connections
 * middleware counts slots reserved between election and successful dial,
 * and falls back to other eligible backends.
 */

import (
	"net"
	"testing"

	"github.com/yyyar/gobetween/balance"
	"github.com/yyyar/gobetween/balance/middleware"
	"github.com/yyyar/gobetween/core"
)

type reservationTestContext struct{}

func (reservationTestContext) String() string { return "reservation-test" }
func (reservationTestContext) Ip() net.IP     { return net.IPv4(127, 0, 0, 1) }
func (reservationTestContext) Port() int      { return 12345 }
func (reservationTestContext) Sni() string    { return "" }

func TestMaxConnectionsMiddlewareCountsReservations(t *testing.T) {
	mw := &middleware.MaxConnectionsMiddleware{Delegate: &balance.RoundrobinBalancer{}}
	ctx := reservationTestContext{}

	// Backend A: max=1, one slot already reserved by a dialing connection
	// (Active=0, Reserved=1) -> must be excluded.
	// Backend B: max=2, one active + zero reserved -> occupied 1 < 2 -> eligible.
	backends := []*core.Backend{
		{
			Target:         core.Target{Host: "a", Port: "1"},
			MaxConnections: 1,
			Stats: core.BackendStats{
				ActiveConnections:   0,
				ReservedConnections: 1,
			},
		},
		{
			Target:         core.Target{Host: "b", Port: "2"},
			MaxConnections: 2,
			Stats: core.BackendStats{
				ActiveConnections:   1,
				ReservedConnections: 0,
			},
		},
	}

	selected, err := mw.Elect(ctx, backends)
	if err != nil {
		t.Fatalf("expected election to succeed via backend B, got error: %v", err)
	}
	if selected.Target.Host != "b" {
		t.Fatalf("expected fallback to backend b, got %s", selected.Target.Host)
	}
}

func TestMaxConnectionsMiddlewareActivePlusReservedBoundary(t *testing.T) {
	mw := &middleware.MaxConnectionsMiddleware{Delegate: &balance.RoundrobinBalancer{}}
	ctx := reservationTestContext{}

	// max=2 with Active=1 and Reserved=1 -> all slots occupied -> excluded.
	full := []*core.Backend{
		{
			Target:         core.Target{Host: "full", Port: "1"},
			MaxConnections: 2,
			Stats: core.BackendStats{
				ActiveConnections:   1,
				ReservedConnections: 1,
			},
		},
	}

	if _, err := mw.Elect(ctx, full); err == nil {
		t.Fatal("expected error when active+reserved reach max_connections")
	}

	// Releasing the reservation (Reserved back to 0, Active stays 1) makes
	// the backend eligible again since 1 < 2.
	full[0].Stats.ReservedConnections = 0
	selected, err := mw.Elect(ctx, full)
	if err != nil {
		t.Fatalf("expected backend eligible after reservation release, got: %v", err)
	}
	if selected.Target.Host != "full" {
		t.Fatalf("unexpected selected backend %s", selected.Target.Host)
	}
}

func TestMaxConnectionsMiddlewareAllReservedFullRejects(t *testing.T) {
	mw := &middleware.MaxConnectionsMiddleware{Delegate: &balance.RoundrobinBalancer{}}
	ctx := reservationTestContext{}

	backends := []*core.Backend{
		{
			Target:         core.Target{Host: "a", Port: "1"},
			MaxConnections: 1,
			Stats:          core.BackendStats{ReservedConnections: 1},
		},
		{
			Target:         core.Target{Host: "b", Port: "2"},
			MaxConnections: 1,
			Stats:          core.BackendStats{ActiveConnections: 1},
		},
		{
			Target: core.Target{Host: "c", Port: "3"},
			// MaxConnections == 0 means unlimited; always eligible.
			MaxConnections: 0,
			Stats:          core.BackendStats{ActiveConnections: 999, ReservedConnections: 999},
		},
	}

	// Only the unlimited backend c is eligible.
	for i := 0; i < 10; i++ {
		selected, err := mw.Elect(ctx, backends)
		if err != nil {
			t.Fatalf("unexpected election error on unlimited backend: %v", err)
		}
		if selected.Target.Host != "c" {
			t.Fatalf("expected only unlimited backend c to be elected, got %s", selected.Target.Host)
		}
	}

	// With the unlimited backend removed, every capped backend is full and
	// election must fail (the server turns this into a rejection + counter).
	capped := backends[:2]
	if _, err := mw.Elect(ctx, capped); err == nil {
		t.Fatal("expected error when all backends are at their occupied limit")
	}
}
