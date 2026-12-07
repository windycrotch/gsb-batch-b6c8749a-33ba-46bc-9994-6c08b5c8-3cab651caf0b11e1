// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

// The database test harness (PGS-800).
//
// A database test starts with newDB(t), which calls REP-400's helper postgresURL first, so the
// test skips (or fails, with TENURE_TEST_EXTERNAL=1) when no server is configured. It gets a
// fresh schema tenure_<8 hex>, where Schema() has run, dropped when the test ends:
//
//	d := newDB(t)
//	db, rec := d.open(t)   // a *sql.DB on the schema through the recording driver, and its recorder
//	d.exec(t, sql, args…)  // the test's own statements, on a raw *sql.DB, never recorded
//
// Every *sql.DB from d.open has its own recorder, which records each statement it runs (its SQL
// text and arguments, as the driver gets them) and can hold a chosen statement back:
//
//	rec.statements()       the recorded statements, in the order they started
//	rec.count()            how many there are
//	rec.reset()            forgets them
//	rec.onStatement(f)     calls f(query) before each later statement is sent, on the caller's
//	                       goroutine; f may block. nil removes it.
//
// Each test uses its own group, group() (g<8 hex>), so tests that share a schema start from no
// rows. Every *sql.DB is closed when the test ends.

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
)

// The environment variables of REP-400.
const (
	envPostgres = "TENURE_TEST_POSTGRES"
	envExternal = "TENURE_TEST_EXTERNAL"
)

// postgresURL returns the connection URL of the database tests' server, from
// TENURE_TEST_POSTGRES (REP-400). It fails the test when TENURE_TEST_EXTERNAL is neither empty,
// 0 nor 1, returns the URL when it is set, fails the test when it is not set and
// TENURE_TEST_EXTERNAL=1, and skips the test otherwise.
func postgresURL(t testing.TB) string {
	t.Helper()
	external := os.Getenv(envExternal)
	if external != "" && external != "0" && external != "1" {
		t.Fatalf("invalid %s=%q: want 0 or 1", envExternal, external)
	}
	if u := os.Getenv(envPostgres); u != "" {
		return u
	}
	if external == "1" {
		t.Fatalf("%s is not set and %s=1", envPostgres, envExternal)
	}
	t.Skipf("%s is not set; this test needs a PostgreSQL server (see .github/CONTRIBUTING.md)", envPostgres)
	return ""
}

// randomHex returns 8 random lower-case hex digits.
func randomHex() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b) // never fails
	return hex.EncodeToString(b)
}

// group returns a new group name, g<8 hex>.
func group() string { return "g" + randomHex() }

// maxOpenConns limits the connections of each *sql.DB a test opens, and maxSchemas the test
// schemas that exist at once, so that the parallel cases of the conformance suites stay within
// the server's default of 100 connections. newDB waits for a free schema.
const (
	maxOpenConns = 4
	maxSchemas   = 8
)

// schemas holds one token per test schema that exists.
var schemas = make(chan struct{}, maxSchemas)

// testDB is one test's schema on the server.
type testDB struct {
	// schema is the test's schema, tenure_<8 hex>, dropped when the test ends.
	schema string
	// url is the server's URL with the schema as search_path.
	url string
	// raw is a *sql.DB on the schema whose statements are not recorded.
	raw *sql.DB
}

// newDB calls postgresURL first, so the test skips or fails without a server, then creates the
// test's schema, runs Schema() in it and drops it when the test ends.
func newDB(t testing.TB) *testDB {
	t.Helper()
	base := postgresURL(t)
	select {
	case schemas <- struct{}{}:
	case <-t.Context().Done():
		t.Fatal("no free test schema before the test ended")
	}
	t.Cleanup(func() { <-schemas })
	d := &testDB{schema: "tenure_" + randomHex()}
	var err error
	if d.url, err = withSearchPath(base, d.schema); err != nil {
		t.Fatal(err)
	}
	d.raw, err = sql.Open("pgx", d.url)
	if err != nil {
		t.Fatalf("open %s: %v", envPostgres, err)
	}
	d.raw.SetMaxOpenConns(maxOpenConns)
	t.Cleanup(func() { _ = d.raw.Close() })
	if _, err := d.raw.ExecContext(t.Context(), "CREATE SCHEMA "+d.schema); err != nil {
		t.Fatalf("create schema %s: %v", d.schema, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := d.raw.ExecContext(ctx, "DROP SCHEMA "+d.schema+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", d.schema, err)
		}
	})
	d.exec(t, Schema())
	return d
}

// withSearchPath returns the URL u with search_path set to schema, a run-time parameter that
// pgx sends when it connects.
func withSearchPath(u, schema string) (string, error) {
	parsed, err := url.Parse(u)
	if err != nil {
		return "", fmt.Errorf("%s is not a URL: %w", envPostgres, err)
	}
	q := parsed.Query()
	q.Set("search_path", schema)
	parsed.RawQuery = q.Encode()
	return parsed.String(), nil
}

// exec runs a statement on the raw *sql.DB, failing the test on an error.
func (d *testDB) exec(t testing.TB, query string, args ...any) sql.Result {
	t.Helper()
	res, err := d.raw.ExecContext(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return res
}

// open returns a new *sql.DB on the test's schema through the recording driver, and its
// recorder. The *sql.DB is closed when the test ends.
func (d *testDB) open(t testing.TB) (*sql.DB, *recorder) {
	t.Helper()
	rec, db := openRecorded(t, d.url)
	return db, rec
}

// openRecorded returns a *sql.DB on url through the recording driver, and its recorder.
func openRecorded(t testing.TB, url string) (*recorder, *sql.DB) {
	t.Helper()
	inner, err := (&stdlib.Driver{}).OpenConnector(url)
	if err != nil {
		t.Fatalf("connector: %v", err)
	}
	rec := &recorder{}
	db := sql.OpenDB(&recConnector{inner: inner, rec: rec})
	db.SetMaxOpenConns(maxOpenConns)
	t.Cleanup(func() { _ = db.Close() })
	return rec, db
}

// statement is one recorded statement: its SQL text and its arguments as the driver got them.
type statement struct {
	query string
	args  []any
}

// recorder records the statements of one *sql.DB (PGS-800).
type recorder struct {
	mu    sync.Mutex
	stmts []statement
	hook  func(query string)
}

// record records a statement and returns the hook to call before it is sent.
func (r *recorder) record(query string, args []driver.NamedValue) func(query string) {
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stmts = append(r.stmts, statement{query: query, args: vals})
	return r.hook
}

// statements returns the recorded statements, in the order they started.
func (r *recorder) statements() []statement {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.stmts)
}

// count returns how many statements were recorded.
func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.stmts)
}

// reset forgets the recorded statements.
func (r *recorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stmts = nil
}

// onStatement makes f run before each later statement is sent, on the goroutine that runs it.
func (r *recorder) onStatement(f func(query string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hook = f
}

// recConnector is a driver.Connector that wraps pgx's and records the statements of its
// connections.
type recConnector struct {
	inner driver.Connector
	rec   *recorder
}

func (c *recConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	pc, ok := conn.(pgxConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("recording driver: %T lacks an interface of pgx's connections", conn)
	}
	return &recConn{pgxConn: pc, rec: c.rec}, nil
}

func (c *recConnector) Driver() driver.Driver { return c.inner.Driver() }

// pgxConn is what the recording driver needs of a connection of pgx's stdlib driver.
type pgxConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.NamedValueChecker
}

// recConn is a connection of pgx's stdlib driver whose statements are recorded. It passes
// every interface of pgx's connection through.
type recConn struct {
	pgxConn
	rec *recorder
}

var _ pgxConn = (*recConn)(nil)

func (c *recConn) before(query string, args []driver.NamedValue) {
	if hook := c.rec.record(query, args); hook != nil {
		hook(query)
	}
}

func (c *recConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.before(query, nil)
	return c.pgxConn.PrepareContext(ctx, query)
}

func (c *recConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.before(query, args)
	return c.pgxConn.ExecContext(ctx, query, args)
}

func (c *recConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.before(query, args)
	return c.pgxConn.QueryContext(ctx, query, args)
}
