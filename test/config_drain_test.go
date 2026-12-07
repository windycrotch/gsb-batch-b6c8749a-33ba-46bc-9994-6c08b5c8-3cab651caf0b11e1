package test

/**
 * config_drain_test.go - verifies the drain_timeout configuration option is
 * decoded from TOML both in [defaults] and per [servers.<name>].
 */

import (
	"os"
	"testing"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/utils/codec"
)

func TestDrainTimeoutConfigDecoding(t *testing.T) {
	// The shipped sample config must keep decoding with the new option.
	data, err := os.ReadFile("../config/gobetween.toml")
	if err != nil {
		t.Fatal(err)
	}
	var cfg config.Config
	if err := codec.Decode(string(data), &cfg, "toml"); err != nil {
		t.Fatalf("decode sample toml: %v", err)
	}
	if cfg.Defaults.DrainTimeout == nil || *cfg.Defaults.DrainTimeout != "0" {
		t.Fatalf("defaults.drain_timeout = %v, want \"0\"", cfg.Defaults.DrainTimeout)
	}
	if _, ok := cfg.Servers["sample"]; !ok {
		t.Fatal("sample server missing from decoded config")
	}

	// A server-level override must decode through the embedded connection options.
	override := `
[servers.x]
bind = "127.0.0.1:0"
protocol = "tcp"
drain_timeout = "750ms"

[servers.x.discovery]
kind = "static"
static_list = ["127.0.0.1:1"]

[servers.x.healthcheck]
kind = "none"
`
	var overrideCfg config.Config
	if err := codec.Decode(override, &overrideCfg, "toml"); err != nil {
		t.Fatalf("decode override toml: %v", err)
	}
	srv := overrideCfg.Servers["x"]
	if srv.DrainTimeout == nil || *srv.DrainTimeout != "750ms" {
		t.Fatalf("server drain_timeout = %v, want \"750ms\"", srv.DrainTimeout)
	}
}
