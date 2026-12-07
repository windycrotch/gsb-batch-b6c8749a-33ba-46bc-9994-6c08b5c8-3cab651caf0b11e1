// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Shard records (PGS-300 to PGS-370).
//
// A shard record is a tenure_shards row: its holder ('' for none), its latest term and the
// version of its latest write, drawn from tenure_shard_versions. Rows are written only by
// Acquire, Release and CloseSession, and never deleted. Every transaction locks shard rows
// before session rows, so Acquire and CloseSession cannot deadlock.

var _ tenure.Store = (*Store)(nil)

// sqlLockRecord reads and locks the shard record, step 1 of PGS-300.
const sqlLockRecord = `SELECT holder, term FROM tenure_shards
WHERE grp = $1 AND space = $2 AND shard = $3 FOR UPDATE`

// sqlLockSessions reads and share-locks the session rows Acquire decides on, the caller's ($2)
// and the record's holder's ($3), step 2 of PGS-300.
const sqlLockSessions = `SELECT holder, expires_at > now() FROM tenure_sessions
WHERE grp = $1 AND holder IN ($2, $3) FOR SHARE`

// sqlGrantRecord grants the locked record to holder $4 at term $5, step 3 of PGS-300.
const sqlGrantRecord = `UPDATE tenure_shards SET holder = $4, term = $5, version = nextval('tenure_shard_versions')
WHERE grp = $1 AND space = $2 AND shard = $3`

// sqlInsertRecord grants an absent record, step 3 of PGS-300. It affects no row when another
// transaction inserted the record first; Acquire then runs again.
const sqlInsertRecord = `INSERT INTO tenure_shards (grp, space, shard, holder, term, version)
VALUES ($1, $2, $3, $4, $5, nextval('tenure_shard_versions'))
ON CONFLICT (grp, space, shard) DO NOTHING`

// sqlRelease clears the record's holder when it names holder $4 at term $5 (PGS-330).
const sqlRelease = `UPDATE tenure_shards SET holder = '', version = nextval('tenure_shard_versions')
WHERE grp = $1 AND space = $2 AND shard = $3 AND holder = $4 AND term = $5`

// sqlHoldings lists the records of space $2 (PGS-340).
const sqlHoldings = `SELECT shard, holder, term, version FROM tenure_shards
WHERE grp = $1 AND space = $2 ORDER BY shard`

// sqlConfirm reads the caller's session row and the record in one plain read (PGS-360).
const sqlConfirm = `SELECT s.expires_at > now(), r.holder, r.term, r.version
FROM tenure_sessions s
LEFT JOIN tenure_shards r ON r.grp = s.grp AND r.space = $3 AND r.shard = $4
WHERE s.grp = $1 AND s.holder = $2`

// acquireRuns is how many times Acquire runs its transaction when its insert conflicts.
const acquireRuns = 3

// errInsertConflict ends a run of Acquire whose insert met a record inserted meanwhile.
var errInsertConflict = errors.New("postgres: insert conflict")

// retryPeriod returns the RetryPeriod of holder's latest Timing in this Store, or
// core.DefaultTiming's when it has none here.
func (s *Store) retryPeriod(holder string) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.sessions[holder]; st != nil && st.timing.RetryPeriod > 0 {
		return st.timing.RetryPeriod
	}
	return core.DefaultTiming.RetryPeriod
}

// checkRecordArgs checks the arguments of a method on a shard record, in parameter order.
func checkRecordArgs(method, holder, space string, shard int) error {
	if d := holderDetail(holder); d != "" {
		return argError(method, "holder", holder, d)
	}
	if d := spaceDetail(space); d != "" {
		return argError(method, "space", space, d)
	}
	if d := shardDetail(shard); d != "" {
		return argError(method, "shard", shard, d)
	}
	return nil
}

// Acquire grants the shard to holder with a new term when the record is absent, names no holder,
// names holder itself, or names a holder whose session row is missing or has expired by now() of
// the database. Otherwise it returns a *tenure.HeldError with the RetryPeriod of holder's latest
// Timing. It needs the live session of holder; otherwise it returns an error matching
// tenure.ErrSessionLost, and holder's session counts as ended in the Store from then on.
//
// It decides in one READ COMMITTED transaction: it locks the record, then share-locks the
// session rows it decides on, holder's and the record's holder's, and then writes. A renewal of
// those sessions waits until Acquire commits. The new term is core.NextTerm of the record's term
// and the Store's wall clock; a term above math.MaxInt64 fails and writes nothing.
func (s *Store) Acquire(ctx context.Context, holder, space string, shard int) (core.Term, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.err != nil {
		return 0, s.err
	}
	if err := checkRecordArgs("Acquire", holder, space, shard); err != nil {
		return 0, err
	}
	if st := s.state(holder); st != nil && st.ended {
		return 0, endedError(holder)
	}
	for range acquireRuns {
		term, err := s.acquire(ctx, holder, space, shard)
		if errors.Is(err, errInsertConflict) {
			continue
		}
		if errors.Is(err, tenure.ErrSessionLost) {
			s.end(holder)
		}
		return term, err
	}
	return 0, fmt.Errorf("postgres: acquire %s/%d: record keeps changing", space, shard)
}

// acquire is one run of Acquire's transaction (PGS-300, PGS-320).
func (s *Store) acquire(ctx context.Context, holder, space string, shard int) (core.Term, error) {
	var term core.Term
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// Step 1: the record, locked.
		var current string
		var prev int64
		found := true
		err := tx.QueryRowContext(ctx, sqlLockRecord, s.group, space, shard).Scan(&current, &prev)
		if errors.Is(err, sql.ErrNoRows) {
			found = false
		} else if err != nil {
			return fmt.Errorf("postgres: Acquire: %w", err)
		}

		// Step 2: the session rows that decide, share-locked.
		other := ""
		if found && current != holder {
			other = current
		}
		live, err := lockSessions(ctx, tx, s.group, holder, other)
		if err != nil {
			return fmt.Errorf("postgres: Acquire: %w", err)
		}
		own, ok := live[holder]
		switch {
		case !ok:
			return lostError(holder, "session row not found")
		case !own:
			return lostError(holder, "session expired")
		case other != "" && live[other]:
			return &tenure.HeldError{Holder: other, RetryAfter: s.retryPeriod(holder)}
		}

		// Step 3: the grant.
		next := core.NextTerm(unsigned(prev), s.now())
		if next > math.MaxInt64 {
			return fmt.Errorf("postgres: acquire %s/%d: term overflow", space, shard)
		}
		if found {
			if _, err := tx.ExecContext(ctx, sqlGrantRecord, s.group, space, shard, holder, int64(next)); err != nil {
				return fmt.Errorf("postgres: Acquire: %w", err)
			}
		} else {
			res, err := tx.ExecContext(ctx, sqlInsertRecord, s.group, space, shard, holder, int64(next))
			if err != nil {
				return fmt.Errorf("postgres: Acquire: %w", err)
			}
			if n, err := res.RowsAffected(); err != nil {
				return fmt.Errorf("postgres: Acquire: %w", err)
			} else if n == 0 {
				return errInsertConflict
			}
		}
		term = next
		return nil
	})
	if err != nil {
		return 0, err
	}
	return term, nil
}

// unsigned returns the term or version v of a bigint column, which the package writes only as 1
// or more; a negative value, which only another writer could store, reads as 0.
func unsigned(v int64) core.Term {
	if v < 0 {
		return 0
	}
	return core.Term(v)
}

// lockSessions share-locks the session rows of holder and other ("" for none) in group and
// returns, for each row found, whether it is live.
func lockSessions(ctx context.Context, tx *sql.Tx, group, holder, other string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, sqlLockSessions, group, holder, other)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	live := map[string]bool{}
	for rows.Next() {
		var h string
		var l bool
		if err := rows.Scan(&h, &l); err != nil {
			return nil, err
		}
		live[h] = l
	}
	return live, rows.Err()
}

// Release clears the record's holder when the record names holder at term, keeping the term and
// writing a new version, with one statement. Any other record, or none, is left as it is, and
// Release still returns nil. It does not look at the session of holder.
func (s *Store) Release(ctx context.Context, holder, space string, shard int, term core.Term) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if err := checkRecordArgs("Release", holder, space, shard); err != nil {
		return err
	}
	if d := termDetail(term); d != "" {
		return argError("Release", "term", term, d)
	}
	if term > math.MaxInt64 {
		// No record holds such a term.
		return nil
	}
	if _, err := s.db.ExecContext(ctx, sqlRelease, s.group, space, shard, holder, int64(term)); err != nil {
		return fmt.Errorf("postgres: Release: %w", err)
	}
	return nil
}

// Holdings returns every record of space, also those with no holder, sorted by shard, with one
// statement. It does not look at sessions.
func (s *Store) Holdings(ctx context.Context, space string) ([]tenure.Holding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.err != nil {
		return nil, s.err
	}
	if d := spaceDetail(space); d != "" {
		return nil, argError("Holdings", "space", space, d)
	}
	rows, err := s.db.QueryContext(ctx, sqlHoldings, s.group, space)
	if err != nil {
		return nil, fmt.Errorf("postgres: Holdings: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []tenure.Holding
	for rows.Next() {
		var shard, term, version int64
		var holder string
		if err := rows.Scan(&shard, &holder, &term, &version); err != nil {
			return nil, fmt.Errorf("postgres: Holdings: %w", err)
		}
		out = append(out, tenure.Holding{Space: space, Shard: int(shard), Holder: holder, Term: unsigned(term), Version: uint64(unsigned(version))})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: Holdings: %w", err)
	}
	return out, nil
}

// Confirm returns the shard's record with one plain read, which shows every write committed
// before the call. A takeover that did not see holder's latest successful renewal held a lock
// that renewal waited for, so it committed before the renewal returned and the read shows it.
// Confirm writes and locks nothing. It needs the live session of holder; otherwise it returns an
// error matching tenure.ErrSessionLost. term is not compared with the record.
func (s *Store) Confirm(ctx context.Context, holder, space string, shard int, term core.Term) (tenure.Holding, error) {
	if err := ctx.Err(); err != nil {
		return tenure.Holding{}, err
	}
	if s.err != nil {
		return tenure.Holding{}, s.err
	}
	if err := checkRecordArgs("Confirm", holder, space, shard); err != nil {
		return tenure.Holding{}, err
	}
	if d := termDetail(term); d != "" {
		return tenure.Holding{}, argError("Confirm", "term", term, d)
	}
	if st := s.state(holder); st != nil && st.ended {
		return tenure.Holding{}, endedError(holder)
	}
	var live bool
	var current sql.NullString
	var recTerm, version sql.NullInt64
	err := s.db.QueryRowContext(ctx, sqlConfirm, s.group, holder, space, shard).Scan(&live, &current, &recTerm, &version)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		s.end(holder)
		return tenure.Holding{}, lostError(holder, "session row not found")
	case err != nil:
		return tenure.Holding{}, fmt.Errorf("postgres: Confirm: %w", err)
	case !live:
		s.end(holder)
		return tenure.Holding{}, lostError(holder, "session expired")
	}
	h := tenure.Holding{Space: space, Shard: shard}
	if current.Valid {
		h.Holder, h.Term, h.Version = current.String, unsigned(recTerm.Int64), uint64(unsigned(version.Int64))
	}
	return h, nil
}
