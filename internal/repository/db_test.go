package repository

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestOpen_AppliesSchema(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
	if err != nil {
		t.Fatalf("query sqlite_master failed: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan failed: %v", err)
		}
		tables = append(tables, name)
	}

	want := map[string]bool{"authors": true, "books": true, "borrowers": true, "loans": true}
	for _, tbl := range tables {
		delete(want, tbl)
	}
	if len(want) != 0 {
		t.Errorf("missing expected tables: %v (got tables: %v)", want, tables)
	}
}

func TestOpen_IdempotentReapply(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("first Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Re-running the embedded schema against an already-migrated
	// connection must be a safe no-op (every statement is IF NOT EXISTS).
	if _, err := db.Exec(initSchema); err != nil {
		t.Errorf("re-applying schema should be idempotent, got error: %v", err)
	}
}

// TestOpen_MigratesLegacyLoansTable proves an existing database created
// before loans.reminded_at existed gets the column added on startup —
// CREATE TABLE IF NOT EXISTS can't retro-fit a column, so Open has to.
func TestOpen_MigratesLegacyLoansTable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")

	// Schema as it was before the remind feature (no reminded_at).
	legacy := `
CREATE TABLE authors (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, bio TEXT NOT NULL DEFAULT '',
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE books (id INTEGER PRIMARY KEY AUTOINCREMENT, isbn TEXT NOT NULL DEFAULT '', title TEXT NOT NULL,
  author_id INTEGER NOT NULL REFERENCES authors (id) ON DELETE RESTRICT, genre TEXT NOT NULL DEFAULT '',
  published_year INTEGER NOT NULL DEFAULT 0, total_copies INTEGER NOT NULL DEFAULT 1 CHECK (total_copies >= 0),
  available_copies INTEGER NOT NULL DEFAULT 1 CHECK (available_copies >= 0 AND available_copies <= total_copies),
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE borrowers (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, email TEXT NOT NULL,
  phone TEXT NOT NULL DEFAULT '', membership_date DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE loans (id INTEGER PRIMARY KEY AUTOINCREMENT,
  book_id INTEGER NOT NULL REFERENCES books (id) ON DELETE RESTRICT,
  borrower_id INTEGER NOT NULL REFERENCES borrowers (id) ON DELETE RESTRICT,
  borrowed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, due_at DATETIME NOT NULL,
  returned_at DATETIME, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);`

	seed, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	if _, err := seed.Exec(legacy); err != nil {
		_ = seed.Close()
		t.Fatalf("create legacy schema: %v", err)
	}
	_ = seed.Close()

	db, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open on a legacy database should succeed: %v", err)
	}
	defer func() { _ = db.Close() }()

	rows, err := db.QueryContext(ctx, "PRAGMA table_info(loans)")
	if err != nil {
		t.Fatalf("inspect loans: %v", err)
	}
	defer func() { _ = rows.Close() }()
	found := false
	for rows.Next() {
		var (
			cid, notNull, pk int
			name, ctype      string
			dflt             sql.NullString
		)
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			t.Fatalf("scan column: %v", err)
		}
		if name == "reminded_at" {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate columns: %v", err)
	}
	if !found {
		t.Error("expected Open to add the reminded_at column to a legacy loans table")
	}
}
