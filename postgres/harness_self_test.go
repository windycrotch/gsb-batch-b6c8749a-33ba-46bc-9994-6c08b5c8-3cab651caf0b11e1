// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"fmt"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// recordingTB is a testing.TB that records how a helper ended. Fatal and Skip end the calling
// goroutine as testing.T's do, so the helper must run on a goroutine of its own.
type recordingTB struct {
	testing.TB
	failed  bool
	skipped bool
	msg     string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fatal(args ...any) { r.end(&r.failed, fmt.Sprint(args...)) }

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.end(&r.failed, fmt.Sprintf(format, args...))
}

func (r *recordingTB) FailNow() { r.end(&r.failed, "") }

func (r *recordingTB) Skip(args ...any) { r.end(&r.skipped, fmt.Sprint(args...)) }

func (r *recordingTB) Skipf(format string, args ...any) {
	r.end(&r.skipped, fmt.Sprintf(format, args...))
}

func (r *recordingTB) SkipNow() { r.end(&r.skipped, "") }

func (r *recordingTB) end(flag *bool, msg string) {
	*flag, r.msg = true, msg
	runtime.Goexit()
}

// TestATREP17PostgresHelper checks REP-400's helper (AT-REP-17): it skips without the server
// variable, fails without it when TENURE_TEST_EXTERNAL=1, fails on any other
// TENURE_TEST_EXTERNAL than empty, 0 or 1, and returns a set value.
func TestATREP17PostgresHelper(t *testing.T) {
	const (
		skip    = envPostgres + " is not set; this test needs a PostgreSQL server (see .github/CONTRIBUTING.md)"
		missing = envPostgres + " is not set and TENURE_TEST_EXTERNAL=1"
		invalid = `invalid TENURE_TEST_EXTERNAL="yes": want 0 or 1`
		url     = "postgres://127.0.0.1:5432/tenure?sslmode=disable"
	)
	tests := []struct {
		name     string
		url      string
		external string
		want     string // the returned URL, or the message
		failed   bool
		skipped  bool
	}{
		{name: "unset", want: skip, skipped: true},
		{name: "unset, external 0", external: "0", want: skip, skipped: true},
		{name: "unset, external 1", external: "1", want: missing, failed: true},
		{name: "unset, external yes", external: "yes", want: invalid, failed: true},
		{name: "set, external yes", url: url, external: "yes", want: invalid, failed: true},
		{name: "set", url: url, want: url},
		{name: "set, external 0", url: url, external: "0", want: url},
		{name: "set, external 1", url: url, external: "1", want: url},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(envPostgres, tt.url)
			t.Setenv(envExternal, tt.external)
			tb := &recordingTB{TB: t}
			var got string
			done := make(chan struct{})
			go func() {
				defer close(done)
				got = postgresURL(tb)
			}()
			<-done
			if tb.failed != tt.failed || tb.skipped != tt.skipped {
				t.Fatalf("failed, skipped = %v, %v (%q), want %v, %v", tb.failed, tb.skipped, tb.msg, tt.failed, tt.skipped)
			}
			if tt.failed || tt.skipped {
				if tb.msg != tt.want {
					t.Errorf("message = %q, want %q", tb.msg, tt.want)
				}
				return
			}
			if got != tt.want {
				t.Errorf("postgresURL = %q, want %q", got, tt.want)
			}
		})
	}
}

var (
	schemaForm = regexp.MustCompile(`^tenure_[0-9a-f]{8}$`)
	groupForm  = regexp.MustCompile(`^g[0-9a-f]{8}$`)
)

// TestHarness checks the harness on a server: the schema and group forms, the search_path of the
// recorded *sql.DB, the recorder's statements, arguments, reset and hook, and the schema's drop
// when the test ends.
func TestHarness(t *testing.T) {
	postgresURL(t)
	var schema string
	ran := false
	t.Run("schema", func(t *testing.T) {
		d := newDB(t)
		schema = d.schema
		if !schemaForm.MatchString(d.schema) {
			t.Errorf("schema %q, want tenure_<8 hex>", d.schema)
		}
		if g := group(); !groupForm.MatchString(g) {
			t.Errorf("group %q, want g<8 hex>", g)
		}
		db, rec := d.open(t)
		var path string
		if err := db.QueryRowContext(t.Context(), "SELECT current_schema()").Scan(&path); err != nil {
			t.Fatal(err)
		}
		if path != d.schema {
			t.Errorf("current_schema() = %q, want %q", path, d.schema)
		}
		if _, err := db.ExecContext(t.Context(), "INSERT INTO tenure_fences (space, shard, term) VALUES ($1, $2, $3)", "x", 0, int64(7)); err != nil {
			t.Fatal(err)
		}
		got := rec.statements()
		want := []statement{
			{query: "SELECT current_schema()", args: []any{}},
			{query: "INSERT INTO tenure_fences (space, shard, term) VALUES ($1, $2, $3)", args: []any{"x", int64(0), int64(7)}},
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("statements = %v, want %v", got, want)
		}
		rec.reset()
		if rec.count() != 0 {
			t.Errorf("count after reset = %d, want 0", rec.count())
		}

		// A hook runs before the statement is sent: a statement it holds back has not run.
		release := make(chan struct{})
		var seen []string
		rec.onStatement(func(q string) {
			seen = append(seen, q)
			if strings.HasPrefix(q, "UPDATE") {
				<-release
			}
		})
		done := make(chan error, 1)
		go func() {
			_, err := db.ExecContext(t.Context(), "UPDATE tenure_fences SET term = 8")
			done <- err
		}()
		time.Sleep(100 * time.Millisecond)
		var term int64
		if err := d.raw.QueryRowContext(t.Context(), "SELECT term FROM tenure_fences").Scan(&term); err != nil {
			t.Fatal(err)
		}
		if term != 7 {
			t.Errorf("term while the UPDATE is held = %d, want 7", term)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		rec.onStatement(nil)
		if !slices.Equal(seen, []string{"UPDATE tenure_fences SET term = 8"}) {
			t.Errorf("hook saw %q", seen)
		}
		ran = true
	})
	if !ran {
		return
	}
	// The subtest's cleanup dropped the schema; ask the server through a new test schema.
	d := newDB(t)
	var n int
	if err := d.raw.QueryRowContext(t.Context(), "SELECT count(*) FROM information_schema.schemata WHERE schema_name = $1", schema).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("schema %s still exists after its test ended", schema)
	}
}
