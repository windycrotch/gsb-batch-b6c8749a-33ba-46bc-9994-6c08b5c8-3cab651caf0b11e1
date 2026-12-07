// Package repository is the data-access layer: plain database/sql
// against SQLite (pure-Go modernc.org/sqlite driver — no CGO, so the
// binary builds and runs anywhere without a C toolchain). No ORM: every
// query is explicit SQL, which keeps them inspectable and means there's
// never a mystery about what actually hits the database.
package repository

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"

	_ "modernc.org/sqlite"
)

//go:embed migrations/0001_init.sql
var initSchema string

// Open opens (creating if necessary) the SQLite database at path, applies
// the embedded schema idempotently, and tunes pragmas for a server
// workload (WAL so readers don't block on a writer, a busy timeout so
// concurrent writers retry instead of failing immediately with
// SQLITE_BUSY, and foreign key enforcement, which SQLite leaves off by
// default unless explicitly enabled per-connection).
func Open(ctx context.Context, path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}

	// SQLite has a single writer; a large pool just adds contention.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA foreign_keys = ON;",
		"PRAGMA journal_mode = WAL;",
		"PRAGMA busy_timeout = 5000;",
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("set pragma %q: %w", p, err)
		}
	}

	if _, err := db.ExecContext(ctx, initSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}

	// SQLite has no "ADD COLUMN IF NOT EXISTS", so an already-migrated
	// database created before loans.reminded_at existed needs the column
	// added explicitly. A fresh database already has it from initSchema,
	// making this a no-op.
	if err := ensureColumn(ctx, db, "loans", "reminded_at", "DATETIME"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ensure loans.reminded_at: %w", err)
	}

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite database: %w", err)
	}

	return db, nil
}

// ensureColumn adds column to table if it isn't already present. Used for
// additive migrations that SQLite's CREATE TABLE IF NOT EXISTS can't
// retro-apply to databases created by an earlier schema version.
func ensureColumn(ctx context.Context, db *sql.DB, table, column, typ string) error {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return fmt.Errorf("inspect table %s: %w", table, err)
	}

	found := false
	for rows.Next() {
		var (
			cid     int
			name    string
			ctype   string
			notNull int
			dflt    sql.NullString
			pk      int
		)
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan table %s columns: %w", table, err)
		}
		if name == column {
			found = true
			break
		}
	}
	scanErr := rows.Err()
	// Close before altering: the pool holds a single connection
	// (SetMaxOpenConns(1) in Open), so an Execute while these rows are
	// still open would wait forever for a free connection.
	if closeErr := rows.Close(); closeErr != nil {
		return fmt.Errorf("close table %s inspection: %w", table, closeErr)
	}
	if scanErr != nil {
		return fmt.Errorf("inspect table %s: %w", table, scanErr)
	}
	if found {
		return nil
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+column+" "+typ); err != nil {
		return fmt.Errorf("add column %s.%s: %w", table, column, err)
	}
	return nil
}
