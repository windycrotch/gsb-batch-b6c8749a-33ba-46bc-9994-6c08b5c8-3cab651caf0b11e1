// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"context"
	"log/slog"
	"strings"
)

// Logging (GSP-900).
//
// memberlist logs through a *log.Logger, one Printf per line, of the form "[LEVEL] memberlist:
// text". The effective configuration's Logger has no prefix and no flags and writes to a
// logWriter, which turns each line into one slog record.

// logLevels maps memberlist's level prefixes to slog levels.
var logLevels = []struct {
	prefix string
	level  slog.Level
}{
	{"[DEBUG]", slog.LevelDebug},
	{"[INFO]", slog.LevelInfo},
	{"[WARN]", slog.LevelWarn},
	{"[ERR]", slog.LevelError},
	{"[ERROR]", slog.LevelError},
}

// logWriter is the writer of memberlist's *log.Logger: it logs each line to logger with the
// attribute component=gossip.
type logWriter struct {
	logger *slog.Logger
}

// Write logs p, one line of memberlist, at the level its prefix names, or at info when it has
// none. It strips the prefix, a leading "memberlist: " and the trailing newline.
func (w *logWriter) Write(p []byte) (int, error) {
	level, msg := parseLine(string(p))
	ctx := context.Background()
	if w.logger.Enabled(ctx, level) {
		w.logger.Log(ctx, level, msg, slog.String("component", "gossip"))
	}
	return len(p), nil
}

// parseLine returns the level and the text of one line of memberlist.
func parseLine(line string) (slog.Level, string) {
	line = strings.TrimSuffix(line, "\n")
	level := slog.LevelInfo
	for _, l := range logLevels {
		if rest, ok := strings.CutPrefix(line, l.prefix); ok {
			level, line = l.level, strings.TrimPrefix(rest, " ")
			break
		}
	}
	return level, strings.TrimPrefix(line, "memberlist: ")
}
