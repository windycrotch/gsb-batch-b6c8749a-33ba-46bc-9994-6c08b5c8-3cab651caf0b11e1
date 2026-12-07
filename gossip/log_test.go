// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hmdsefi/tenure/gossip"
)

// TestATGSP21Logging checks the logging adapter: memberlist's lines reach Config.Logger at their
// levels, without the prefixes, with component=gossip; with a nil Logger they are discarded.
func TestATGSP21Logging(t *testing.T) {
	rec := newRecorder(slog.LevelDebug)
	m, err := gossip.Members(gossip.Config{Logger: slog.New(rec)})
	if err != nil {
		t.Fatal(err)
	}
	l := gossip.EffectiveConfig(m).Logger
	l.Printf("[DEBUG] memberlist: a")
	l.Printf("[INFO] memberlist: b")
	l.Printf("[WARN] memberlist: c")
	l.Printf("[ERR] memberlist: d")
	l.Printf("e")
	l.Printf("[ERROR] f")
	l.Printf("[ERR] Failed to shutdown transport: g")
	l.Printf("[WARN] memberlist: two\nlines")
	want := []string{
		"DEBUG a component=gossip",
		"INFO b component=gossip",
		"WARN c component=gossip",
		"ERROR d component=gossip",
		"INFO e component=gossip",
		"ERROR f component=gossip",
		"ERROR Failed to shutdown transport: g component=gossip",
		"WARN two\nlines component=gossip",
	}
	if got := rec.lines(); !slices.Equal(got, want) {
		t.Errorf("records:\n  %q\nwant:\n  %q", got, want)
	}

	// A disabled level is not logged.
	quiet := newRecorder(slog.LevelWarn)
	m, err = gossip.Members(gossip.Config{Logger: slog.New(quiet)})
	if err != nil {
		t.Fatal(err)
	}
	l = gossip.EffectiveConfig(m).Logger
	l.Printf("[DEBUG] memberlist: a")
	l.Printf("[ERR] memberlist: d")
	if got := quiet.lines(); !slices.Equal(got, []string{"ERROR d component=gossip"}) {
		t.Errorf("records at warn and above: %q, want only d", got)
	}

	// A nil Logger discards the lines: they reach neither slog's default logger nor the log
	// package's.
	def := newRecorder(slog.LevelDebug)
	old := slog.Default()
	slog.SetDefault(slog.New(def))
	m, err = gossip.Members(gossip.Config{})
	if err != nil {
		t.Fatal(err)
	}
	gossip.EffectiveConfig(m).Logger.Printf("[ERR] memberlist: discarded")
	slog.SetDefault(old)
	if got := def.lines(); len(got) != 0 {
		t.Errorf("with a nil Logger, the default logger got %q, want nothing", got)
	}

	t.Run("standard error", func(t *testing.T) {
		// With a nil Logger, nothing reaches standard error while members join, gossip and
		// leave; with a Logger, memberlist's lines reach it.
		f, err := os.CreateTemp(t.TempDir(), "stderr")
		if err != nil {
			t.Fatal(err)
		}
		saved := os.Stderr
		os.Stderr = f
		defer func() { os.Stderr = saved }()

		rec := newRecorder(slog.LevelDebug)
		ctx := context.Background()
		a := newMembership(t, testConfig())
		mustJoin(t, a, member("m0"))
		cfg := testConfig(a.GossipAddr())
		cfg.Logger = slog.New(rec)
		b := newMembership(t, cfg)
		mustJoin(t, b, member("m1"))
		waitView(t, mustWatch(t, a), "m0 and m1", hasIDs("m0", "m1"))
		for _, m := range []*gossip.Membership{a, b} {
			if err := m.Leave(ctx); err != nil {
				t.Fatalf("Leave() = %v", err)
			}
		}
		os.Stderr = saved
		out, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != 0 {
			t.Errorf("standard error with a nil Logger:\n%s", out)
		}
		lines := rec.lines()
		if len(lines) == 0 {
			t.Fatal("no record reached the Logger")
		}
		for _, l := range lines {
			if !strings.Contains(l, " component=gossip") || strings.Contains(l, "[DEBUG]") || strings.Contains(l, " memberlist: ") {
				t.Errorf("record %q, want the text without prefixes and component=gossip", l)
			}
		}
	})
}

// recorder is a slog.Handler that keeps each record as "LEVEL message key=value...", the
// handler's own attributes first. Handlers made by WithAttrs keep their records in the same list.
type recorder struct {
	min   slog.Level
	attrs []slog.Attr
	store *store
}

// store holds the records of a recorder and of the handlers made from it.
type store struct {
	mu   sync.Mutex
	recs []string
}

// newRecorder returns a recorder of the records at level and above.
func newRecorder(level slog.Level) *recorder {
	return &recorder{min: level, store: &store{}}
}

func (r *recorder) Enabled(_ context.Context, l slog.Level) bool { return l >= r.min }

func (r *recorder) Handle(_ context.Context, rec slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s", rec.Level, rec.Message)
	for _, a := range r.attrs {
		fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
	}
	rec.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
		return true
	})
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	r.store.recs = append(r.store.recs, b.String())
	return nil
}

func (r *recorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &recorder{min: r.min, attrs: append(slices.Clone(r.attrs), attrs...), store: r.store}
}

func (r *recorder) WithGroup(string) slog.Handler { return r }

// lines returns the records so far.
func (r *recorder) lines() []string {
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	return slices.Clone(r.store.recs)
}
