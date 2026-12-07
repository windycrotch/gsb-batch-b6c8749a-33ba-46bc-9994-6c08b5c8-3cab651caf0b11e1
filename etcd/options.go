// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"errors"
	"fmt"
	"log/slog"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure/core"
)

// config is what NewStore and NewMembers share: the client, the prefix and the options.
type config struct {
	// client is the client passed in. Every request goes through its KV, Lease and Watcher
	// fields, read at the time of the request, never cached.
	client *clientv3.Client
	// prefix is P of the key layout (keys.go).
	prefix string

	// err is the first configuration problem found (ETC-010); every method returns it first.
	err error

	timing core.Timing
	logger *slog.Logger
}

// kv returns the client's KV field, read now: every KV request goes through it.
func (c *config) kv() clientv3.KV { return c.client.KV }

// lease returns the client's Lease field, read now: every Lease request goes through it.
func (c *config) lease() clientv3.Lease { return c.client.Lease }

// watcher returns the client's Watcher field, read now: every watch goes through it.
func (c *config) watcher() clientv3.Watcher { return c.client.Watcher }

// newConfig checks client, prefix and opts in ETC-010's order and keeps the first problem as
// err.
func newConfig(client *clientv3.Client, prefix string, opts []Option) config {
	c := config{
		client: client,
		prefix: prefix,
		timing: core.DefaultTiming,
		logger: slog.New(slog.DiscardHandler),
	}
	switch {
	case client == nil:
		c.err = errors.New("etcd: nil client")
	case prefixDetail(prefix) != "":
		c.err = fmt.Errorf("etcd: invalid prefix %q: %s", prefix, prefixDetail(prefix))
	}
	for _, o := range opts {
		if o.apply == nil {
			continue
		}
		if err := o.apply(&c); err != nil && c.err == nil {
			c.err = err
		}
	}
	return c
}

// Option configures a Store or a Members. Pass options to NewStore or NewMembers; each takes
// every option and uses those that apply to it.
type Option struct {
	apply func(c *config) error
}

// WithTiming sets the Timing of a Members' own member key: its lease lasts LeaseDuration,
// rounded up to a whole second, and a lost lease is replaced every RetryPeriod until a
// replacement succeeds. The Timing must be valid; the default is core.DefaultTiming. A Store
// ignores it: a session uses the Timing passed with its KeepAlive.
func WithTiming(t core.Timing) Option {
	return Option{apply: func(c *config) error {
		if err := t.Validate(); err != nil {
			return fmt.Errorf("etcd: WithTiming: %w", err)
		}
		c.timing = t
		return nil
	}}
}

// WithLogger sets the logger. nil, and the default, discard every record.
func WithLogger(l *slog.Logger) Option {
	return Option{apply: func(c *config) error {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		c.logger = l
		return nil
	}}
}
