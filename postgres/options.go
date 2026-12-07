// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// Defaults of the options (PGS-030).
const (
	defaultPollInterval = time.Second
	defaultGC           = time.Hour
)

// config is what NewStore and NewMembers share: the database, the group and the options.
type config struct {
	db    *sql.DB
	group string

	// err is the first configuration problem found (PGS-030); every method returns it first.
	err error

	timing       core.Timing
	pollInterval time.Duration
	gc           time.Duration
	logger       *slog.Logger
}

// newConfig checks db, group and opts in PGS-030's order and keeps the first problem as err.
func newConfig(db *sql.DB, group string, opts []Option) config {
	c := config{
		db:           db,
		group:        group,
		timing:       core.DefaultTiming,
		pollInterval: defaultPollInterval,
		gc:           defaultGC,
		logger:       slog.New(slog.DiscardHandler),
	}
	switch {
	case db == nil:
		c.err = errors.New("postgres: nil database")
	case nameDetail(group) != "":
		c.err = fmt.Errorf("postgres: invalid group %q: %s", group, nameDetail(group))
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

// WithTiming sets the Timing of a Members' own member row: the row stays live for LeaseDuration
// after each heartbeat, and the heartbeat runs every RetryPeriod. The Timing must be valid; the
// default is core.DefaultTiming. A Store ignores it: a session uses the Timing passed with its
// KeepAlive.
func WithTiming(t core.Timing) Option {
	return Option{apply: func(c *config) error {
		if err := t.Validate(); err != nil {
			return fmt.Errorf("postgres: WithTiming: %w", err)
		}
		c.timing = t
		return nil
	}}
}

// WithPollInterval sets how often a Members reads the group while a Watch channel is open. d
// must be more than 0; the default is one second. A Store ignores it.
func WithPollInterval(d time.Duration) Option {
	return Option{apply: func(c *config) error {
		if d <= 0 {
			return fmt.Errorf("postgres: WithPollInterval(%v): want more than 0", d)
		}
		c.pollInterval = d
		return nil
	}}
}

// WithGC sets how often a Store deletes the group's session rows, and a Members the group's
// member rows, that expired long ago: at most once per d, after a successful renewal or
// heartbeat, each deletes the rows that expired more than d ago and more than their own lease
// duration ago. 0 turns the deletion off. d must not be negative; the default is one hour.
func WithGC(d time.Duration) Option {
	return Option{apply: func(c *config) error {
		if d < 0 {
			return fmt.Errorf("postgres: WithGC(%v): want 0 or more", d)
		}
		c.gc = d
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

// FenceOption configures a call of Fence or Check. The zero value changes nothing.
type FenceOption struct {
	apply func(c *fenceConfig)
}

// UseShardTable makes Fence and Check use the shard's own record in tenure_shards, the one a
// Store of group keeps, as the fence, in place of a row of tenure_fences. Acquire already raised
// that record's term, so Fence raises nothing: both Fence and Check share-lock the record and
// fail unless it holds the shard's term, and a takeover by another holder waits until the
// transaction ends. Use it when the shard's state is in the same database as the group's
// records. group must be a valid group name. When several UseShardTable options are passed, the
// last one counts.
func UseShardTable(group string) FenceOption {
	return FenceOption{apply: func(c *fenceConfig) {
		c.shardTable = true
		c.group = group
	}}
}
