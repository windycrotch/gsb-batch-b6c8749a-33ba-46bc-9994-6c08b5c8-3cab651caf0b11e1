// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/hashicorp/memberlist"
)

// Profile selects memberlist's timing defaults: how often members probe and gossip, and how long
// they wait before they suspect a member and declare it failed.
type Profile int

const (
	// LAN suits members in one data centre: memberlist.DefaultLANConfig. It is the zero value.
	LAN Profile = iota
	// Local suits members on one host, for example in tests: memberlist.DefaultLocalConfig.
	Local
	// WAN suits members spread across regions: memberlist.DefaultWANConfig.
	WAN
)

// MaxMemberData is the largest encoded member a Membership can gossip, in bytes: memberlist's
// limit on node metadata, memberlist.MetaMaxSize.
const MaxMemberData = 512

// ErrNotJoined is returned by the methods that change the member that joined when the
// Membership has not joined.
var ErrNotJoined = errors.New("gossip: not joined")

// ErrMemberTooLarge is wrapped by the error Join returns when the encoded member, with room for a
// later LeaveAt, is larger than MaxMemberData.
var ErrMemberTooLarge = errors.New("gossip: member data too large")

// Default values of Config fields left zero.
const (
	defaultBindAddr       = "0.0.0.0"
	defaultBindPort       = 7946
	defaultRetryInterval  = time.Second
	defaultRejoinInterval = 30 * time.Second
	maxClusterLabel       = memberlist.LabelMaxSize
)

// Config configures a Membership. The zero value is valid: it listens on port 7946 of every
// address, with the LAN profile, founds a cluster of its own, and neither encrypts nor labels
// its gossip.
type Config struct {
	// BindAddr is the host:port gossip listens on, over TCP and UDP. The host is an IP address,
	// or empty for every address; port 0 picks a free port. "" means ":7946".
	BindAddr string

	// AdvertiseAddr is the ip:port other members use to reach this member, for example the
	// address of a NAT. "" lets memberlist choose: the bound address, or a private address of the
	// host when gossip listens on every address. When BindAddr's port is 0, memberlist
	// advertises the port it picks instead of this one.
	AdvertiseAddr string

	// Seeds are the host or host:port addresses of members to join through. A seed without a
	// port uses the port of BindAddr. A host name is resolved at each attempt. With no seed, or
	// none but this member's own address, Join founds a new cluster.
	Seeds []string

	// Profile selects memberlist's timing defaults.
	Profile Profile

	// Cluster labels every gossip message. Members with different labels never see each other.
	// It is at most 255 bytes; "" sends unlabeled messages.
	Cluster string

	// SecretKeys are AES keys of 16, 24 or 32 bytes that encrypt gossip. The first key encrypts;
	// every key decrypts, so keys can be rotated by rolling restarts. Members without a key in
	// common never see each other. Empty means no encryption.
	SecretKeys [][]byte

	// RetryInterval is the time between join attempts when no seed answers. 0 means 1s.
	RetryInterval time.Duration

	// RejoinInterval is the time between joins through Seeds after Join, which merge clusters
	// that formed separately. 0 means 30s; a negative value never rejoins.
	RejoinInterval time.Duration

	// Logger receives memberlist's log lines, at their levels, with the attribute
	// component=gossip. nil discards them.
	Logger *slog.Logger

	// Tune, when not nil, has the last word on memberlist's configuration: Members calls it once
	// with the configuration built from the fields above. Join then sets the node name to the
	// member's ID and installs the Membership's delegates, replacing what Tune set there.
	Tune func(*memberlist.Config)
}

// Members checks cfg and returns a Membership that has not joined. It opens no socket and starts
// no goroutine; Join does. The fields are checked in order and the first problem is returned.
// Members keeps its own copies of Seeds and SecretKeys.
func Members(cfg Config) (*Membership, error) {
	bindHost, bindPort, err := checkConfig(&cfg)
	if err != nil {
		return nil, err
	}
	cfg.Seeds = slices.Clone(cfg.Seeds)
	keys := make([][]byte, len(cfg.SecretKeys))
	for i, k := range cfg.SecretKeys {
		keys[i] = slices.Clone(k)
	}
	cfg.SecretKeys = keys
	if cfg.RetryInterval == 0 {
		cfg.RetryInterval = defaultRetryInterval
	}
	if cfg.RejoinInterval == 0 {
		cfg.RejoinInterval = defaultRejoinInterval
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	cfg.Logger = logger
	ml, err := effectiveConfig(&cfg, bindHost, bindPort)
	if err != nil {
		return nil, err
	}
	return newMembership(cfg, ml), nil
}

// checkConfig checks cfg's fields in order and returns the first problem, or the host and port
// gossip binds to.
func checkConfig(cfg *Config) (bindHost string, bindPort int, err error) {
	bindHost, bindPort = defaultBindAddr, defaultBindPort
	if cfg.BindAddr != "" {
		host, port, reason := splitAddr(cfg.BindAddr, 0)
		if reason != "" {
			return "", 0, fmt.Errorf("gossip: BindAddr %q: %s", cfg.BindAddr, reason)
		}
		if host != "" {
			bindHost = host
		}
		bindPort = port
	}
	if cfg.AdvertiseAddr != "" {
		host, _, reason := splitAddr(cfg.AdvertiseAddr, 1)
		if reason == "" && host == "" {
			reason = "host must be an IP address"
		}
		if reason != "" {
			return "", 0, fmt.Errorf("gossip: AdvertiseAddr %q: %s", cfg.AdvertiseAddr, reason)
		}
	}
	for i, s := range cfg.Seeds {
		if s == "" {
			return "", 0, fmt.Errorf("gossip: Seeds[%d] is empty", i)
		}
	}
	switch cfg.Profile {
	case LAN, Local, WAN:
	default:
		return "", 0, fmt.Errorf("gossip: unknown Profile %d", cfg.Profile)
	}
	if len(cfg.Cluster) > maxClusterLabel {
		return "", 0, fmt.Errorf("gossip: Cluster is %d bytes, limit %d", len(cfg.Cluster), maxClusterLabel)
	}
	for i, k := range cfg.SecretKeys {
		switch len(k) {
		case 16, 24, 32:
		default:
			return "", 0, fmt.Errorf("gossip: SecretKeys[%d] is %d bytes, want 16, 24 or 32", i, len(k))
		}
	}
	if cfg.RetryInterval < 0 {
		return "", 0, fmt.Errorf("gossip: RetryInterval %v is negative", cfg.RetryInterval)
	}
	return bindHost, bindPort, nil
}

// splitAddr splits addr into an IP host, which may be empty, and a port of at least minPort. It
// returns the reason addr is not valid, or "".
func splitAddr(addr string, minPort int) (host string, port int, reason string) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, err.Error()
	}
	if host != "" && net.ParseIP(host) == nil {
		return "", 0, "host must be an IP address"
	}
	port, err = strconv.Atoi(p)
	if err != nil || port < minPort || port > 65535 {
		return "", 0, fmt.Sprintf("port must be %d to 65535", minPort)
	}
	return host, port, ""
}

// profileConfig returns memberlist's default configuration of p.
func profileConfig(p Profile) *memberlist.Config {
	switch p {
	case Local:
		return memberlist.DefaultLocalConfig()
	case WAN:
		return memberlist.DefaultWANConfig()
	default:
		return memberlist.DefaultLANConfig()
	}
}

// effectiveConfig builds memberlist's configuration from cfg, which checkConfig accepted: the
// profile's defaults, the addresses, the label, the keyring, DeadNodeReclaimTime and the logger,
// and then Tune, called once. It returns a copy made after Tune, so a Tune that keeps the pointer
// cannot change it later.
func effectiveConfig(cfg *Config, bindHost string, bindPort int) (*memberlist.Config, error) {
	c := profileConfig(cfg.Profile)
	c.BindAddr = bindHost
	c.BindPort = bindPort
	c.AdvertisePort = bindPort
	if cfg.AdvertiseAddr != "" {
		host, port, _ := splitAddr(cfg.AdvertiseAddr, 1)
		c.AdvertiseAddr = host
		c.AdvertisePort = port
	}
	c.Label = cfg.Cluster
	if len(cfg.SecretKeys) > 0 {
		kr, err := memberlist.NewKeyring(cfg.SecretKeys, cfg.SecretKeys[0])
		if err != nil {
			return nil, fmt.Errorf("gossip: SecretKeys: %w", err)
		}
		c.Keyring = kr
	}
	// A member that restarts at a new address is accepted once memberlist has counted its old
	// incarnation dead for one probe interval.
	c.DeadNodeReclaimTime = c.ProbeInterval
	c.Logger = log.New(&logWriter{logger: cfg.Logger}, "", 0)
	c.LogOutput = nil
	if cfg.Tune != nil {
		cfg.Tune(c)
	}
	eff := *c
	return &eff, nil
}
