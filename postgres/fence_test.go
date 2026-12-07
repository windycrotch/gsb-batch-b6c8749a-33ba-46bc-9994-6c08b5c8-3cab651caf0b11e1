// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// rc is the isolation of the transactions Fence needs.
var rc = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// shardAt returns shard id of space x at term.
func shardAt(id int, term core.Term) *tenure.Shard {
	return &tenure.Shard{Space: "x", ID: id, Term: term}
}

// inTx runs f in a transaction of db with opts and commits it when f returns nil; otherwise it
// rolls the transaction back. It returns f's error, or the error of the begin or the commit.
func inTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions, f func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// fenceIn runs Fence, or Check when check is set, alone in a READ COMMITTED transaction of db.
func fenceIn(ctx context.Context, db *sql.DB, check bool, shard *tenure.Shard, opts ...FenceOption) error {
	return inTx(ctx, db, rc, func(tx *sql.Tx) error {
		if check {
			return Check(ctx, tx, shard, opts...)
		}
		return Fence(ctx, tx, shard, opts...)
	})
}

// wantFenced checks that err matches tenure.ErrNotOwner with the text of a fence of x/id at
// term got for term want.
func wantFenced(t testing.TB, call string, err error, id int, got, want core.Term) {
	t.Helper()
	text := fmt.Sprintf("postgres: fence of x/%d is at term %d, not %d: tenure: not owner", id, got, want)
	if !errors.Is(err, tenure.ErrNotOwner) || err.Error() != text {
		t.Fatalf("%s = %s, want %s (matching tenure.ErrNotOwner)", call, errText(err), text)
	}
}

// fenceRow reads the fence of x/id; ok is false when there is none.
func (d *testDB) fenceRow(t testing.TB, id int) (term int64, ok bool) {
	t.Helper()
	err := d.raw.QueryRowContext(context.Background(), "SELECT term FROM tenure_fences WHERE space = 'x' AND shard = $1", id).Scan(&term)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return term, true
}

// backendPID returns the server process ID of tx's connection.
func backendPID(t testing.TB, tx *sql.Tx) int64 {
	t.Helper()
	var pid int64
	if err := tx.QueryRowContext(t.Context(), "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return pid
}

// waitBlockedBy waits until a server process waits for a lock that the process pid holds.
func waitBlockedBy(t testing.TB, d *testDB, pid int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var n int
		if err := d.raw.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE $1::int = ANY (pg_blocking_pids(pid))", pid).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no statement waits for process %d", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// notYet fails the test when done has a value already.
func notYet[V any](t testing.TB, what string, done <-chan V) {
	t.Helper()
	select {
	case v := <-done:
		t.Fatalf("%s returned %v while the other transaction is open", what, v)
	default:
	}
}

// within returns the value of done, failing the test after five seconds.
func within[V any](t testing.TB, what string, done <-chan V) V {
	t.Helper()
	select {
	case v := <-done:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return after the other transaction ended", what)
		panic("unreachable")
	}
}

// TestATPGS20FenceOutcomes checks PGS-600 and PGS-630: the first Fence of a shard inserts its
// fence at the term, Fence at the same term succeeds, a higher term raises the fence, and a lower
// term fails with an error matching tenure.ErrNotOwner and leaves the fence as it is. Fence and
// Check check their arguments in order, after the context, with no statement. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS20FenceOutcomes(t *testing.T) {
	d := newDB(t)
	db, rec := d.open(t)

	steps := []struct {
		term     core.Term
		wantErr  bool
		wantRow  int64
		scenario string
	}{
		{11, false, 11, "first raise inserts"},
		{11, false, 11, "same term"},
		{12, false, 12, "higher term raises"},
		{11, true, 12, "lower term"},
	}
	for _, s := range steps {
		err := fenceIn(t.Context(), db, false, shardAt(0, s.term))
		if s.wantErr {
			wantFenced(t, "Fence at term 11 after 12", err, 0, 12, 11)
		} else if err != nil {
			t.Fatalf("%s: Fence(x/0 at %d) = %v", s.scenario, s.term, err)
		}
		if got, ok := d.fenceRow(t, 0); !ok || got != s.wantRow {
			t.Fatalf("%s: fence of x/0 = %d, %v, want %d", s.scenario, got, ok, s.wantRow)
		}
	}
	if err := fenceIn(t.Context(), db, false, shardAt(1, math.MaxInt64)); err != nil {
		t.Fatalf("Fence(x/1 at math.MaxInt64) = %v", err)
	}
	if got, _ := d.fenceRow(t, 1); got != math.MaxInt64 {
		t.Fatalf("fence of x/1 = %d, want %d", got, int64(math.MaxInt64))
	}

	// Argument errors, in order, with no statement.
	tx, err := db.BeginTx(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	rec.reset()
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	shard := func(space string, id int, term core.Term) *tenure.Shard {
		return &tenure.Shard{Space: space, ID: id, Term: term}
	}
	for _, method := range []string{"Fence", "Check"} {
		call := Fence
		if method == "Check" {
			call = Check
		}
		tests := []struct {
			name string
			err  error
			want string
		}{
			{"canceled", call(canceled, nil, nil, UseShardTable("")), "context canceled"},
			{"nil tx", call(ctx, nil, nil, UseShardTable("")), "postgres: " + method + ": nil transaction"},
			{"nil shard", call(ctx, tx, nil, UseShardTable("")), "postgres: " + method + ": nil shard"},
			{"group", call(ctx, tx, shard("a/b", -1, 0), UseShardTable("")), "postgres: " + method + `: invalid group "": is empty`},
			{"group zero byte", call(ctx, tx, shard("x", 0, 1), UseShardTable("g\x00")), "postgres: " + method + `: invalid group "g\x00": contains a zero byte`},
			{"last group counts", call(ctx, tx, shard("x", 0, 0), UseShardTable(""), UseShardTable("g")), "postgres: " + method + ": invalid term 0: is 0"},
			{"term 0", call(ctx, tx, shard("a/b", -1, 0), FenceOption{}), "postgres: " + method + ": invalid term 0: is 0"},
			{"term too big", call(ctx, tx, shard("a/b", -1, math.MaxInt64+1)), "postgres: " + method + ": invalid term 9223372036854775808: is above 9223372036854775807"},
			{"shard", call(ctx, tx, shard("a/b", -1, 11)), "postgres: " + method + ": invalid shard -1: is negative"},
			{"space", call(ctx, tx, shard("a/b", 0, 11)), "postgres: " + method + `: invalid space "a/b": contains "/"`},
			{"empty space", call(ctx, tx, shard("", 0, 11)), "postgres: " + method + `: invalid space "": is empty`},
			{"reserved space", call(ctx, tx, shard("slot", 0, 11), UseShardTable("g")), "postgres: " + method + `: invalid space "slot": is reserved`},
		}
		for _, tt := range tests {
			if got := errText(tt.err); got != tt.want {
				t.Errorf("%s %s = %s, want %s", method, tt.name, got, tt.want)
			}
		}
		if err := call(canceled, tx, shardAt(0, 12)); !errors.Is(err, context.Canceled) {
			t.Errorf("%s with a canceled context = %v, want context.Canceled", method, err)
		}
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d statements ran, want 0: %v", n, rec.statements())
	}
}

// TestATPGS21FenceIsolation checks PGS-600's isolation guard: Fence in a REPEATABLE READ or
// SERIALIZABLE transaction fails and writes nothing, also when the fence exists, while Fence in a
// READ COMMITTED transaction raises it. The acceptance test's steps were written from the
// issue's text: the original text is unavailable.
func TestATPGS21FenceIsolation(t *testing.T) {
	d := newDB(t)
	const want = "postgres: Fence needs a READ COMMITTED transaction"
	// x/0 has no fence, x/1 has one at term 5.
	d.exec(t, "INSERT INTO tenure_fences (space, shard, term) VALUES ('x', 1, 5)")
	for _, level := range []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelSerializable} {
		for _, id := range []int{0, 1} {
			// The transaction commits: whatever Fence wrote would stay.
			var fenceErr error
			if err := inTx(t.Context(), d.raw, &sql.TxOptions{Isolation: level}, func(tx *sql.Tx) error {
				fenceErr = Fence(t.Context(), tx, shardAt(id, 11))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if errText(fenceErr) != want || errors.Is(fenceErr, tenure.ErrNotOwner) {
				t.Fatalf("Fence(x/%d) in %v = %s, want %s", id, level, errText(fenceErr), want)
			}
			got, ok := d.fenceRow(t, id)
			if id == 0 && ok {
				t.Fatalf("Fence in %v wrote a fence of x/0 at term %d", level, got)
			}
			if id == 1 && got != 5 {
				t.Fatalf("Fence in %v changed the fence of x/1 to %d, want 5", level, got)
			}
		}
	}
	for _, id := range []int{0, 1} {
		if err := fenceIn(t.Context(), d.raw, false, shardAt(id, 11)); err != nil {
			t.Fatalf("Fence(x/%d) in READ COMMITTED = %v", id, err)
		}
		if got, _ := d.fenceRow(t, id); got != 11 {
			t.Fatalf("fence of x/%d after Fence in READ COMMITTED = %d, want 11", id, got)
		}
	}
}

// TestATPGS22Check checks PGS-610 and PGS-620: Check passes at the fence's term and fails above,
// below and without a fence; a raise waits for an open Check transaction, a Check waits for an
// open raise, and a Check after a committed raise fails. The acceptance test's steps were written
// from the issue's text: the original text is unavailable.
func TestATPGS22Check(t *testing.T) {
	d := newDB(t)
	if err := fenceIn(t.Context(), d.raw, false, shardAt(0, 11)); err != nil {
		t.Fatal(err)
	}
	if err := fenceIn(t.Context(), d.raw, true, shardAt(0, 11)); err != nil {
		t.Fatalf("Check(x/0 at 11) = %v", err)
	}
	wantFenced(t, "Check(x/0 at 10)", fenceIn(t.Context(), d.raw, true, shardAt(0, 10)), 0, 11, 10)
	wantFenced(t, "Check(x/0 at 12)", fenceIn(t.Context(), d.raw, true, shardAt(0, 12)), 0, 11, 12)
	wantFenced(t, "Check(x/1 at 11)", fenceIn(t.Context(), d.raw, true, shardAt(1, 11)), 1, 0, 11)
	if _, ok := d.fenceRow(t, 1); ok {
		t.Fatal("Check wrote a fence")
	}

	// A raise waits for an open Check transaction.
	tx1, err := d.raw.BeginTx(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Rollback() }()
	if err := Check(t.Context(), tx1, shardAt(0, 11)); err != nil {
		t.Fatalf("Check(x/0 at 11) = %v", err)
	}
	pid1 := backendPID(t, tx1)
	raised := make(chan error, 1)
	go func() { raised <- fenceIn(t.Context(), d.raw, false, shardAt(0, 12)) }()
	waitBlockedBy(t, d, pid1)
	notYet(t, "Fence(x/0 at 12)", raised)
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := within(t, "Fence(x/0 at 12)", raised); err != nil {
		t.Fatalf("Fence(x/0 at 12) = %v", err)
	}
	wantFenced(t, "Check(x/0 at 11) after the raise", fenceIn(t.Context(), d.raw, true, shardAt(0, 11)), 0, 12, 11)

	// A Check waits for an open raise, and then sees it.
	tx2, err := d.raw.BeginTx(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback() }()
	if err := Fence(t.Context(), tx2, shardAt(0, 13)); err != nil {
		t.Fatalf("Fence(x/0 at 13) = %v", err)
	}
	pid2 := backendPID(t, tx2)
	checked := make(chan error, 1)
	go func() { checked <- fenceIn(t.Context(), d.raw, true, shardAt(0, 12)) }()
	waitBlockedBy(t, d, pid2)
	notYet(t, "Check(x/0 at 12)", checked)
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	wantFenced(t, "Check(x/0 at 12) after the raise to 13", within(t, "Check(x/0 at 12)", checked), 0, 13, 12)
	if err := fenceIn(t.Context(), d.raw, true, shardAt(0, 13)); err != nil {
		t.Fatalf("Check(x/0 at 13) = %v", err)
	}
}

// TestATPGS23ShardTableFence checks PGS-640: with UseShardTable, Fence and Check pass at the term
// Acquire granted and fail at any other term or without a record, write no fence, and work in any
// isolation; a takeover waits for an open Check transaction, and the old term's Check fails
// after it. The acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATPGS23ShardTableFence(t *testing.T) {
	d := newDB(t)
	g := group()
	s1, _ := d.store(t, g)
	keepAlive(t, s1, "a/1", T)
	term := acquire(t, s1, "a/1", "x", 0)
	use := UseShardTable(g)

	for _, check := range []bool{false, true} {
		call := map[bool]string{false: "Fence", true: "Check"}[check]
		if err := fenceIn(t.Context(), d.raw, check, shardAt(0, term), use); err != nil {
			t.Fatalf("%s(x/0 at %d) = %v", call, term, err)
		}
		wantFenced(t, call+" below the term", fenceIn(t.Context(), d.raw, check, shardAt(0, term-1), use), 0, term, term-1)
		wantFenced(t, call+" above the term", fenceIn(t.Context(), d.raw, check, shardAt(0, term+1), use), 0, term, term+1)
		wantFenced(t, call+" without a record", fenceIn(t.Context(), d.raw, check, shardAt(1, term), use), 1, 0, term)
		wantFenced(t, call+" of another group", fenceIn(t.Context(), d.raw, check, shardAt(0, term), UseShardTable(g+"2")), 0, 0, term)
		if err := inTx(t.Context(), d.raw, &sql.TxOptions{Isolation: sql.LevelSerializable}, func(tx *sql.Tx) error {
			if check {
				return Check(t.Context(), tx, shardAt(0, term), use)
			}
			return Fence(t.Context(), tx, shardAt(0, term), use)
		}); err != nil {
			t.Fatalf("%s(x/0 at %d) in SERIALIZABLE = %v", call, term, err)
		}
	}
	var fences int
	if err := d.raw.QueryRowContext(t.Context(), "SELECT count(*) FROM tenure_fences").Scan(&fences); err != nil {
		t.Fatal(err)
	}
	if fences != 0 {
		t.Fatalf("%d fences written, want 0", fences)
	}

	// a/1 writes under the share lock; a new incarnation ends its session; a takeover waits.
	tx1, err := d.raw.BeginTx(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Rollback() }()
	if err := Check(t.Context(), tx1, shardAt(0, term), use); err != nil {
		t.Fatalf("Check(x/0 at %d) = %v", term, err)
	}
	pid1 := backendPID(t, tx1)
	s2, _ := d.store(t, g)
	keepAlive(t, s2, "a/2", T)
	keepAlive(t, s2, "b/1", T)
	type grant struct {
		term core.Term
		err  error
	}
	taken := make(chan grant, 1)
	go func() {
		next, err := s2.Acquire(context.Background(), "b/1", "x", 0)
		taken <- grant{next, err}
	}()
	waitBlockedBy(t, d, pid1)
	notYet(t, "Acquire(b/1)", taken)
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	got := within(t, "Acquire(b/1)", taken)
	if got.err != nil || got.term <= term {
		t.Fatalf("Acquire(b/1) = %d, %v, want a term above %d", got.term, got.err, term)
	}
	wantFenced(t, "Check at the old term", fenceIn(t.Context(), d.raw, true, shardAt(0, term), use), 0, got.term, term)
	if err := fenceIn(t.Context(), d.raw, true, shardAt(0, got.term), use); err != nil {
		t.Fatalf("Check(x/0 at %d) = %v", got.term, err)
	}
}

// TestATPGS24SingleOwnerHistory checks PGS-650: the owner at term 100 and the owner at term 200
// each write in a loop of READ COMMITTED transactions that call Check before the write; the
// owner at term 200 starts, at a point the seed chooses, with a transaction that calls Fence and
// reads the state. For 20 seeds the committed writes form a run of term 100 followed by a run of
// term 200, the owner at term 200 reads every write of term 100, and every write of term 100
// after the raise fails with an error matching tenure.ErrNotOwner. A write's sequence number is
// drawn after its transaction locked the fence, a lock held until it commits, so the sequence
// order of the two owners' writes is their commit order. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATPGS24SingleOwnerHistory(t *testing.T) {
	d := newDB(t)
	d.exec(t, "CREATE TABLE writes (seq bigserial PRIMARY KEY, shard bigint NOT NULL, term bigint NOT NULL)")
	const oldWrites, newWrites = 30, 10
	// Each seed uses its own shard, id.
	id := -1
	for seed := range uint64(20) {
		id++
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			if err := fenceIn(t.Context(), d.raw, false, shardAt(id, 100)); err != nil {
				t.Fatal(err)
			}
			start := rand.New(rand.NewPCG(seed, 0)).IntN(oldWrites) //nolint:gosec // G404: a test's seeded choice.
			write := func(tx *sql.Tx, term int64, r *rand.Rand) error {
				time.Sleep(time.Duration(r.IntN(2000)) * time.Microsecond)
				_, err := tx.ExecContext(t.Context(), "INSERT INTO writes (shard, term) VALUES ($1, $2)", id, term)
				return err
			}
			started := make(chan struct{})
			var wg sync.WaitGroup
			var oldOK, read int
			wg.Go(func() {
				r := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // G404: a test's seeded jitter.
				failed := false
				for i := range oldWrites {
					if i == start {
						close(started)
					}
					err := inTx(t.Context(), d.raw, rc, func(tx *sql.Tx) error {
						if err := Check(t.Context(), tx, shardAt(id, 100)); err != nil {
							return err
						}
						return write(tx, 100, r)
					})
					switch {
					case err == nil && failed:
						t.Errorf("write %d of term 100 committed after one failed", i)
					case err == nil:
						oldOK++
					case errors.Is(err, tenure.ErrNotOwner):
						if want := fmt.Sprintf("postgres: fence of x/%d is at term 200, not 100: tenure: not owner", id); err.Error() != want {
							t.Errorf("write %d of term 100 = %v, want %s", i, err, want)
						}
						failed = true
					default:
						t.Errorf("write %d of term 100 = %v", i, err)
					}
				}
			})
			wg.Go(func() {
				r := rand.New(rand.NewPCG(seed, 2)) //nolint:gosec // G404: a test's seeded jitter.
				<-started
				err := inTx(t.Context(), d.raw, rc, func(tx *sql.Tx) error {
					if err := Fence(t.Context(), tx, shardAt(id, 200)); err != nil {
						return err
					}
					if err := tx.QueryRowContext(t.Context(), "SELECT count(*) FROM writes WHERE shard = $1", id).Scan(&read); err != nil {
						return err
					}
					return write(tx, 200, r)
				})
				if err != nil {
					t.Errorf("first write of term 200 = %v", err)
					return
				}
				for i := 1; i < newWrites; i++ {
					if err := inTx(t.Context(), d.raw, rc, func(tx *sql.Tx) error {
						if err := Check(t.Context(), tx, shardAt(id, 200)); err != nil {
							return err
						}
						return write(tx, 200, r)
					}); err != nil {
						t.Errorf("write %d of term 200 = %v", i, err)
					}
				}
			})
			wg.Wait()

			var history string
			if err := d.raw.QueryRowContext(t.Context(), "SELECT coalesce(string_agg(term::text, ' ' ORDER BY seq), '') FROM writes WHERE shard = $1", id).Scan(&history); err != nil {
				t.Fatal(err)
			}
			want := strings.TrimSpace(strings.Repeat("100 ", oldOK) + strings.Repeat("200 ", newWrites))
			if history != want {
				t.Fatalf("writes in commit order: %s\nwant %d of term 100, then %d of term 200", history, oldOK, newWrites)
			}
			if oldOK < start || read != oldOK {
				t.Fatalf("%d writes of term 100 committed, the owner at term 200 read %d; want at least %d, and all", oldOK, read, start)
			}
		})
	}
}
