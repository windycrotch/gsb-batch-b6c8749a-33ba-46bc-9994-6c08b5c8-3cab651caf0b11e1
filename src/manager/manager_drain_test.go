package manager

/**
 * manager_drain_test.go - covers drain_timeout defaulting/validation in
 * prepareConfig and the Shutdown() fan-out used by process signal handling.
 */

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/utils"
)

func parsedDrain(cfg config.Server) time.Duration {
	return utils.ParseDurationOrDefault(*cfg.DrainTimeout, 0)
}

var managerDrainTestSeq atomic.Uint64

func drainTestConfig(drain *string) config.Server {
	cfg := config.Server{
		Bind:     "127.0.0.1:0",
		Protocol: "tcp",
		Balance:  "roundrobin",
		Discovery: &config.DiscoveryConfig{
			Kind:                  "static",
			Interval:              "0",
			Timeout:               "0",
			StaticDiscoveryConfig: &config.StaticDiscoveryConfig{StaticList: []string{"127.0.0.1:1"}},
		},
	}
	if drain != nil {
		cfg.DrainTimeout = drain
	}
	return cfg
}

func strPtr(s string) *string { return &s }

func TestPrepareConfigDrainTimeoutDefault(t *testing.T) {
	initDefaults()

	// Server without an explicit drain_timeout inherits the default ("0").
	prepared, err := prepareConfig("drain-default", drainTestConfig(nil), defaults)
	if err != nil {
		t.Fatalf("prepareConfig: %v", err)
	}
	if prepared.DrainTimeout == nil {
		t.Fatal("DrainTimeout should be defaulted")
	}
	if *prepared.DrainTimeout != "0" {
		t.Fatalf("default DrainTimeout = %q, want \"0\"", *prepared.DrainTimeout)
	}
	if d := parsedDrain(prepared); d != 0 {
		t.Fatalf("default drain duration = %v, want 0", d)
	}
}

func TestPrepareConfigDrainTimeoutOverride(t *testing.T) {
	initDefaults()

	prepared, err := prepareConfig("drain-override", drainTestConfig(strPtr("750ms")), defaults)
	if err != nil {
		t.Fatalf("prepareConfig: %v", err)
	}
	if *prepared.DrainTimeout != "750ms" {
		t.Fatalf("DrainTimeout = %q, want 750ms", *prepared.DrainTimeout)
	}
	if d := parsedDrain(prepared); d != 750*time.Millisecond {
		t.Fatalf("parsed drain = %v, want 750ms", d)
	}
}

func TestPrepareConfigDrainTimeoutInvalid(t *testing.T) {
	initDefaults()

	_, err := prepareConfig("drain-invalid", drainTestConfig(strPtr("not-a-duration")), defaults)
	if err == nil {
		t.Fatal("expected validation error for invalid drain_timeout")
	}
}

// TestManagerCreateAndShutdown exercises the full manager path: Create runs
// prepareConfig + tcp.New + Start, and Shutdown stops every server through
// the new drain-aware Stop.
func TestManagerCreateAndShutdown(t *testing.T) {
	initDefaults()

	name := fmt.Sprintf("manager-drain-%d", managerDrainTestSeq.Add(1))
	cfg := drainTestConfig(strPtr("100ms"))

	if err := Create(name, cfg); err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() {
		// Ensure the global registry entry is removed even if Shutdown below
		// already stopped the server (Stop is idempotent).
		_ = Delete(name)
	})

	servers.RLock()
	_, ok := servers.m[name]
	servers.RUnlock()
	if !ok {
		t.Fatal("server was not registered by Create")
	}

	done := make(chan struct{})
	go func() {
		Shutdown()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("manager.Shutdown did not return")
	}
}
