// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"bytes"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/gossip"
)

// TestATGSP01ConfigChecks checks every field's message, that the first invalid field wins, that
// the zero Config is valid, and that Members opens no socket.
func TestATGSP01ConfigChecks(t *testing.T) {
	key := func(n int) []byte { return bytes.Repeat([]byte{7}, n) }
	tests := []struct {
		name string
		cfg  gossip.Config
		want string
	}{
		{"BindAddr without port", gossip.Config{BindAddr: "127.0.0.1"},
			`gossip: BindAddr "127.0.0.1": address 127.0.0.1: missing port in address`},
		{"BindAddr port too large", gossip.Config{BindAddr: "127.0.0.1:65536"},
			`gossip: BindAddr "127.0.0.1:65536": port must be 0 to 65535`},
		{"BindAddr negative port", gossip.Config{BindAddr: "127.0.0.1:-1"},
			`gossip: BindAddr "127.0.0.1:-1": port must be 0 to 65535`},
		{"BindAddr named port", gossip.Config{BindAddr: ":gossip"},
			`gossip: BindAddr ":gossip": port must be 0 to 65535`},
		{"BindAddr host name", gossip.Config{BindAddr: "localhost:7946"},
			`gossip: BindAddr "localhost:7946": host must be an IP address`},
		{"AdvertiseAddr without host", gossip.Config{AdvertiseAddr: ":7946"},
			`gossip: AdvertiseAddr ":7946": host must be an IP address`},
		{"AdvertiseAddr host name", gossip.Config{AdvertiseAddr: "node.example:7946"},
			`gossip: AdvertiseAddr "node.example:7946": host must be an IP address`},
		{"AdvertiseAddr port 0", gossip.Config{AdvertiseAddr: "10.0.0.1:0"},
			`gossip: AdvertiseAddr "10.0.0.1:0": port must be 1 to 65535`},
		{"AdvertiseAddr without port", gossip.Config{AdvertiseAddr: "10.0.0.1"},
			`gossip: AdvertiseAddr "10.0.0.1": address 10.0.0.1: missing port in address`},
		{"empty seed", gossip.Config{Seeds: []string{"10.0.0.1", ""}},
			`gossip: Seeds[1] is empty`},
		{"Profile 3", gossip.Config{Profile: 3}, `gossip: unknown Profile 3`},
		{"Profile -1", gossip.Config{Profile: -1}, `gossip: unknown Profile -1`},
		{"Cluster 256 bytes", gossip.Config{Cluster: strings.Repeat("c", 256)},
			`gossip: Cluster is 256 bytes, limit 255`},
		{"empty key", gossip.Config{SecretKeys: [][]byte{nil}},
			`gossip: SecretKeys[0] is 0 bytes, want 16, 24 or 32`},
		{"key of 15 bytes", gossip.Config{SecretKeys: [][]byte{key(16), key(15)}},
			`gossip: SecretKeys[1] is 15 bytes, want 16, 24 or 32`},
		{"negative RetryInterval", gossip.Config{RetryInterval: -time.Second},
			`gossip: RetryInterval -1s is negative`},
		{
			"first invalid field wins",
			gossip.Config{
				BindAddr:      "127.0.0.1:1",
				AdvertiseAddr: "10.0.0.1:0",
				Seeds:         []string{""},
				Profile:       9,
				Cluster:       strings.Repeat("c", 300),
				SecretKeys:    [][]byte{key(1)},
				RetryInterval: -1,
			},
			`gossip: AdvertiseAddr "10.0.0.1:0": port must be 1 to 65535`,
		},
		{
			"first invalid field wins after AdvertiseAddr",
			gossip.Config{Profile: 9, Cluster: strings.Repeat("c", 300), SecretKeys: [][]byte{key(1)}, RetryInterval: -1},
			`gossip: unknown Profile 9`,
		},
	}
	for _, tc := range tests {
		m, err := gossip.Members(tc.cfg)
		if err == nil || err.Error() != tc.want {
			t.Errorf("%s: Members() = %v, %v; want error %q", tc.name, m, err, tc.want)
		}
	}

	// Every field invalid: fixing them one at a time, in field order, reports the next one.
	all := gossip.Config{
		BindAddr:      "127.0.0.1:x",
		AdvertiseAddr: "10.0.0.1:0",
		Seeds:         []string{""},
		Profile:       9,
		Cluster:       strings.Repeat("c", 300),
		SecretKeys:    [][]byte{key(1)},
		RetryInterval: -1,
	}
	order := []struct {
		want string
		fix  func(*gossip.Config)
	}{
		{`gossip: BindAddr "127.0.0.1:x": port must be 0 to 65535`, func(c *gossip.Config) { c.BindAddr = "" }},
		{`gossip: AdvertiseAddr "10.0.0.1:0": port must be 1 to 65535`, func(c *gossip.Config) { c.AdvertiseAddr = "" }},
		{`gossip: Seeds[0] is empty`, func(c *gossip.Config) { c.Seeds = nil }},
		{`gossip: unknown Profile 9`, func(c *gossip.Config) { c.Profile = gossip.LAN }},
		{`gossip: Cluster is 300 bytes, limit 255`, func(c *gossip.Config) { c.Cluster = "" }},
		{`gossip: SecretKeys[0] is 1 bytes, want 16, 24 or 32`, func(c *gossip.Config) { c.SecretKeys = nil }},
		{`gossip: RetryInterval -1ns is negative`, func(c *gossip.Config) { c.RetryInterval = 0 }},
	}
	for _, o := range order {
		if m, err := gossip.Members(all); err == nil || err.Error() != o.want {
			t.Errorf("field order: Members() = %v, %v; want error %q", m, err, o.want)
		}
		o.fix(&all)
	}
	if _, err := gossip.Members(all); err != nil {
		t.Errorf("field order: Members() with every field fixed = %v", err)
	}

	valid := []gossip.Config{
		{},
		{BindAddr: ":0"},
		{BindAddr: "[::1]:65535", AdvertiseAddr: "[2001:db8::1]:1"},
		{Seeds: []string{"10.0.0.1", "node.example:7946", "[::1]:7946"}},
		{Profile: gossip.Local},
		{Profile: gossip.WAN},
		{Cluster: strings.Repeat("c", 255)},
		{SecretKeys: [][]byte{key(16), key(24), key(32)}},
		{RetryInterval: time.Millisecond, RejoinInterval: -time.Second},
	}
	for i, cfg := range valid {
		m, err := gossip.Members(cfg)
		if err != nil || m == nil {
			t.Errorf("valid config %d: Members() = %v, %v; want a Membership", i, m, err)
		} else if a := m.GossipAddr(); a != "" {
			t.Errorf("valid config %d: GossipAddr() = %q before Join, want \"\"", i, a)
		}
	}

	if gossip.MaxMemberData != memberlist.MetaMaxSize {
		t.Errorf("MaxMemberData = %d, want memberlist.MetaMaxSize %d", gossip.MaxMemberData, memberlist.MetaMaxSize)
	}

	// Members opens no socket: the configured port is still free, over TCP and UDP.
	port := freePort(t)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if _, err := gossip.Members(gossip.Config{BindAddr: addr}); err != nil {
		t.Fatalf("Members(BindAddr %s) = %v", addr, err)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("after Members, listen tcp %s: %v", addr, err)
	}
	_ = l.Close()
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatalf("after Members, listen udp %s: %v", addr, err)
	}
	_ = pc.Close()
}

// TestEffectiveConfig checks the memberlist configuration Members builds: the profile's
// defaults, the addresses, the label, the keyring, DeadNodeReclaimTime, the logger, and Tune,
// called once with the last word.
func TestEffectiveConfig(t *testing.T) {
	profiles := []struct {
		profile gossip.Profile
		base    *memberlist.Config
	}{
		{gossip.LAN, memberlist.DefaultLANConfig()},
		{gossip.Local, memberlist.DefaultLocalConfig()},
		{gossip.WAN, memberlist.DefaultWANConfig()},
	}
	for _, p := range profiles {
		m, err := gossip.Members(gossip.Config{Profile: p.profile})
		if err != nil {
			t.Fatal(err)
		}
		c := gossip.EffectiveConfig(m)
		b := p.base
		type timing struct {
			TCPTimeout, PushPullInterval, ProbeInterval, ProbeTimeout, GossipInterval, GossipToTheDeadTime time.Duration
			IndirectChecks, RetransmitMult, SuspicionMult, GossipNodes                                     int
		}
		got := timing{c.TCPTimeout, c.PushPullInterval, c.ProbeInterval, c.ProbeTimeout, c.GossipInterval,
			c.GossipToTheDeadTime, c.IndirectChecks, c.RetransmitMult, c.SuspicionMult, c.GossipNodes}
		want := timing{b.TCPTimeout, b.PushPullInterval, b.ProbeInterval, b.ProbeTimeout, b.GossipInterval,
			b.GossipToTheDeadTime, b.IndirectChecks, b.RetransmitMult, b.SuspicionMult, b.GossipNodes}
		if got != want {
			t.Errorf("profile %d: timing %+v, want %+v", p.profile, got, want)
		}
		if c.DeadNodeReclaimTime != b.ProbeInterval {
			t.Errorf("profile %d: DeadNodeReclaimTime %v, want ProbeInterval %v", p.profile, c.DeadNodeReclaimTime, b.ProbeInterval)
		}
		if c.BindAddr != "0.0.0.0" || c.BindPort != 7946 || c.AdvertiseAddr != "" || c.AdvertisePort != 7946 {
			t.Errorf("profile %d: bind %s:%d, advertise %q:%d; want 0.0.0.0:7946 and \"\":7946",
				p.profile, c.BindAddr, c.BindPort, c.AdvertiseAddr, c.AdvertisePort)
		}
		if c.Label != "" || c.Keyring != nil || c.SecretKey != nil {
			t.Errorf("profile %d: Label %q, Keyring %v, SecretKey %v; want none", p.profile, c.Label, c.Keyring, c.SecretKey)
		}
		if c.Logger == nil || c.LogOutput != nil {
			t.Errorf("profile %d: Logger %v, LogOutput %v; want a Logger and no LogOutput", p.profile, c.Logger, c.LogOutput)
		}
		if c.Logger != nil && (c.Logger.Prefix() != "" || c.Logger.Flags() != 0) {
			t.Errorf("profile %d: Logger prefix %q, flags %d; want none", p.profile, c.Logger.Prefix(), c.Logger.Flags())
		}
		if retry, rejoin := gossip.Intervals(m); retry != time.Second || rejoin != 30*time.Second {
			t.Errorf("profile %d: RetryInterval %v, RejoinInterval %v; want 1s and 30s", p.profile, retry, rejoin)
		}
	}

	// A BindAddr without a host binds every address; its port is also the advertised port.
	m, err := gossip.Members(gossip.Config{BindAddr: ":9000"})
	if err != nil {
		t.Fatal(err)
	}
	if c := gossip.EffectiveConfig(m); c.BindAddr != "0.0.0.0" || c.BindPort != 9000 || c.AdvertiseAddr != "" || c.AdvertisePort != 9000 {
		t.Errorf("BindAddr :9000: bind %s:%d, advertise %q:%d; want 0.0.0.0:9000 and \"\":9000",
			c.BindAddr, c.BindPort, c.AdvertiseAddr, c.AdvertisePort)
	}

	k1, k2 := bytes.Repeat([]byte{1}, 16), bytes.Repeat([]byte{2}, 32)
	keys := [][]byte{k1, k2}
	var calls int
	var tuned *memberlist.Config
	m, err = gossip.Members(gossip.Config{
		BindAddr:       "127.0.0.1:0",
		AdvertiseAddr:  "192.0.2.7:7000",
		Cluster:        "blue",
		SecretKeys:     keys,
		RetryInterval:  250 * time.Millisecond,
		RejoinInterval: -1,
		Profile:        gossip.Local,
		Tune: func(c *memberlist.Config) {
			calls++
			tuned = c
			// Tune sees the configuration built from the fields.
			if c.Label != "blue" || c.BindAddr != "127.0.0.1" || c.Keyring == nil {
				t.Errorf("Tune got Label %q, BindAddr %q, Keyring %v", c.Label, c.BindAddr, c.Keyring)
			}
			c.ProbeInterval = 123 * time.Millisecond
			c.GossipNodes = 9
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("Tune called %d times by Members, want 1", calls)
	}
	// A Tune that keeps the pointer cannot change the configuration later.
	tuned.GossipNodes = 1
	keys[0][0] = 9 // nor can the caller's keys
	c := gossip.EffectiveConfig(m)
	if c.BindAddr != "127.0.0.1" || c.BindPort != 0 || c.AdvertiseAddr != "192.0.2.7" || c.AdvertisePort != 7000 {
		t.Errorf("bind %s:%d, advertise %s:%d; want 127.0.0.1:0 and 192.0.2.7:7000", c.BindAddr, c.BindPort, c.AdvertiseAddr, c.AdvertisePort)
	}
	if c.Label != "blue" {
		t.Errorf("Label %q, want blue", c.Label)
	}
	if c.ProbeInterval != 123*time.Millisecond || c.GossipNodes != 9 {
		t.Errorf("after Tune: ProbeInterval %v, GossipNodes %d; want 123ms and 9", c.ProbeInterval, c.GossipNodes)
	}
	// DeadNodeReclaimTime is the profile's ProbeInterval, set before Tune.
	if want := memberlist.DefaultLocalConfig().ProbeInterval; c.DeadNodeReclaimTime != want {
		t.Errorf("DeadNodeReclaimTime %v, want %v", c.DeadNodeReclaimTime, want)
	}
	if c.Keyring == nil {
		t.Fatal("Keyring nil, want one")
	}
	if got := c.Keyring.GetPrimaryKey(); !bytes.Equal(got, bytes.Repeat([]byte{1}, 16)) {
		t.Errorf("primary key %x, want the first key", got)
	}
	if got := c.Keyring.GetKeys(); len(got) != 2 || !bytes.Equal(got[0], bytes.Repeat([]byte{1}, 16)) || !bytes.Equal(got[1], k2) {
		t.Errorf("keys %x, want the two keys, the first one first", got)
	}
	if !c.GossipVerifyIncoming || !c.GossipVerifyOutgoing {
		t.Errorf("GossipVerifyIncoming %v, GossipVerifyOutgoing %v; want both on", c.GossipVerifyIncoming, c.GossipVerifyOutgoing)
	}
	if retry, rejoin := gossip.Intervals(m); retry != 250*time.Millisecond || rejoin != -1 {
		t.Errorf("RetryInterval %v, RejoinInterval %v; want 250ms and -1ns", retry, rejoin)
	}
}

// freePort returns a port of 127.0.0.1 that was free for both TCP and UDP a moment ago.
func freePort(t *testing.T) int {
	t.Helper()
	for range 50 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port //nolint:errcheck // a TCP listener's address
		pc, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		_ = l.Close()
		if err == nil {
			_ = pc.Close()
			return port
		}
	}
	t.Fatal("no port of 127.0.0.1 free for both TCP and UDP")
	return 0
}
