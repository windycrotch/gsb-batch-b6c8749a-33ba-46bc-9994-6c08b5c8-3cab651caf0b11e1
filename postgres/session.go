// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Sessions (PGS-100, PGS-200 to PGS-240).
//
// A session is a tenure_sessions row, live while expires_at > now() on the database's clock.
// The Store keeps, per holder, what it knows of the holder's session: active from its first
// successful KeepAlive here, with the Timing of its latest one, and ended once the Store has
// seen it end (lost, expired or closed). An ended holder stays ended for the Store's life, and
// every call that needs its session then returns ErrSessionLost without a statement.

// sqlOpenSession opens the session of holder $2 of member $3 with lease $4 ms, or renews its
// row when that row is live (PGS-210). It affects no row when the row exists and has expired.
const sqlOpenSession = `INSERT INTO tenure_sessions AS s (grp, holder, member, lease_ms, renewed_at, expires_at)
VALUES ($1, $2, $3, $4::bigint, now(), now() + $4::bigint * interval '1 millisecond')
ON CONFLICT (grp, holder) DO UPDATE
SET lease_ms = EXCLUDED.lease_ms, renewed_at = EXCLUDED.renewed_at, expires_at = EXCLUDED.expires_at
WHERE s.expires_at > now()`

// sqlEndIncarnations ends every other live session of member $2, in the transaction that opens
// holder $3's (PGS-210).
const sqlEndIncarnations = `UPDATE tenure_sessions SET expires_at = now()
WHERE grp = $1 AND member = $2 AND holder <> $3 AND expires_at > now()`

// sqlRenewSession renews the live session of holder $2 with lease $3 ms (PGS-220). It affects no
// row when the row is missing or has expired.
const sqlRenewSession = `UPDATE tenure_sessions
SET lease_ms = $3::bigint, renewed_at = now(), expires_at = now() + $3::bigint * interval '1 millisecond'
WHERE grp = $1 AND holder = $2 AND expires_at > now()`

// sqlSessionExists tells a renewal that affected no row whether the row is there (PGS-220).
const sqlSessionExists = `SELECT EXISTS (SELECT 1 FROM tenure_sessions WHERE grp = $1 AND holder = $2)`

// sqlCloseShards clears holder $2 from its shard records, keeping their terms (PGS-230).
const sqlCloseShards = `UPDATE tenure_shards SET holder = '', version = nextval('tenure_shard_versions')
WHERE grp = $1 AND holder = $2`

// sqlCloseSlots clears holder $2 from its slot records (PGS-230).
const sqlCloseSlots = `UPDATE tenure_slots SET holder = '' WHERE grp = $1 AND holder = $2`

// sqlCloseSession ends the session of holder $2 of member $3 for good, writing an ended row for
// a holder that has none, so that it can never open one (PGS-230).
const sqlCloseSession = `INSERT INTO tenure_sessions AS s (grp, holder, member, lease_ms, renewed_at, expires_at)
VALUES ($1, $2, $3, 0, now(), now())
ON CONFLICT (grp, holder) DO UPDATE SET expires_at = LEAST(s.expires_at, now())`

// sqlGCSessions deletes the group's session rows that expired more than $2 ms ago and more than
// their own lease ago (PGS-240).
const sqlGCSessions = `DELETE FROM tenure_sessions
WHERE grp = $1 AND expires_at + GREATEST($2::bigint, lease_ms) * interval '1 millisecond' < now()`

// session is what the Store knows of one holder's session. The Store's mu guards it.
type session struct {
	// timing is the Timing of the latest successful KeepAlive.
	timing core.Timing
	// ended is set once the session has ended here; it stays set.
	ended bool
}

// leaseMillis returns d in whole milliseconds, rounded up: a lease the database holds is never
// shorter than the one asked for (PGS-020).
func leaseMillis(d time.Duration) int64 {
	ms := d.Milliseconds()
	if time.Duration(ms)*time.Millisecond < d {
		ms++
	}
	return ms
}

// lostError returns the error of a session found lost by a statement (PGS-220).
func lostError(holder, reason string) error {
	return fmt.Errorf("postgres: session %q lost: %s: %w", holder, reason, tenure.ErrSessionLost)
}

// endedError returns the error of a call that needs the session of a holder the Store knows
// has ended; no statement runs (PGS-220).
func endedError(holder string) error {
	return fmt.Errorf("postgres: session %q ended: %w", holder, tenure.ErrSessionLost)
}

// state returns what the Store knows of holder's session, nil when it knows nothing.
func (s *Store) state(holder string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[holder]
}

// end marks holder's session as ended here, for the Store's life.
func (s *Store) end(holder string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.sessions[holder]; st != nil {
		st.ended = true
		return
	}
	s.sessions[holder] = &session{ended: true}
}

// KeepAlive opens a session for holder, or renews the session it has, with timing's
// LeaseDuration, rounded up to a whole millisecond, measured from now() of the database.
// Opening a session ends every other live session of the same member ID in the same
// transaction. A renewal fails with an error matching tenure.ErrSessionLost when the session's
// row is missing or has expired, also when its holder was replaced or closed, and from then on
// every call that needs that session fails at once. After a successful KeepAlive, and at most
// once per the WithGC interval, KeepAlive deletes session rows of the group that expired long
// ago; a failure of that deletion is logged and does not fail KeepAlive.
func (s *Store) KeepAlive(ctx context.Context, holder string, timing core.Timing) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("KeepAlive", "holder", holder, d)
	}
	if err := timing.Validate(); err != nil {
		return fmt.Errorf("postgres: KeepAlive: %w", err)
	}
	st := s.state(holder)
	if st != nil && st.ended {
		return endedError(holder)
	}
	lease := leaseMillis(timing.LeaseDuration)
	var err error
	if st == nil {
		err = s.open(ctx, holder, lease)
	} else {
		err = s.renew(ctx, holder, lease)
	}
	if errors.Is(err, tenure.ErrSessionLost) {
		s.end(holder)
		return err
	}
	if err != nil {
		return err
	}
	s.mu.Lock()
	if st := s.sessions[holder]; st == nil {
		s.sessions[holder] = &session{timing: timing}
	} else if !st.ended {
		st.timing = timing
	}
	s.mu.Unlock()
	s.collect(ctx)
	return nil
}

// open opens the session of holder and ends the other sessions of its member, in one READ
// COMMITTED transaction (PGS-210).
func (s *Store) open(ctx context.Context, holder string, lease int64) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlOpenSession, s.group, holder, memberOf(holder), lease)
		if err != nil {
			return fmt.Errorf("postgres: KeepAlive: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil {
			return fmt.Errorf("postgres: KeepAlive: %w", err)
		} else if n == 0 {
			return lostError(holder, "session expired")
		}
		if _, err := tx.ExecContext(ctx, sqlEndIncarnations, s.group, memberOf(holder), holder); err != nil {
			return fmt.Errorf("postgres: KeepAlive: %w", err)
		}
		return nil
	})
}

// renew renews the live session of holder with one statement (PGS-220).
func (s *Store) renew(ctx context.Context, holder string, lease int64) error {
	res, err := s.db.ExecContext(ctx, sqlRenewSession, s.group, holder, lease)
	if err != nil {
		return fmt.Errorf("postgres: KeepAlive: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: KeepAlive: %w", err)
	}
	if n == 1 {
		return nil
	}
	var exists bool
	if err := s.db.QueryRowContext(ctx, sqlSessionExists, s.group, holder).Scan(&exists); err != nil {
		return fmt.Errorf("postgres: KeepAlive: %w", err)
	}
	if !exists {
		return lostError(holder, "session row not found")
	}
	return lostError(holder, "session expired")
}

// CloseSession ends the session of holder for good, also for a holder that is unknown or already
// ended: it clears holder from every shard record and slot record that names it, keeping the
// terms, and marks its session row ended, writing one for a holder that has none, all in one
// transaction. From then on every call that needs the session of holder fails with an error
// matching tenure.ErrSessionLost, in this Store and in every other.
func (s *Store) CloseSession(ctx context.Context, holder string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("CloseSession", "holder", holder, d)
	}
	// The holder must not renew from here on, whatever the transaction's outcome.
	s.end(holder)
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, q := range []string{sqlCloseShards, sqlCloseSlots} {
			if _, err := tx.ExecContext(ctx, q, s.group, holder); err != nil {
				return fmt.Errorf("postgres: CloseSession: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, sqlCloseSession, s.group, holder, memberOf(holder)); err != nil {
			return fmt.Errorf("postgres: CloseSession: %w", err)
		}
		return nil
	})
}

// collect deletes the group's long-expired session rows, at most once per the GC interval of
// the Store's monotonic clock (PGS-240). A failure is logged at Warn.
func (s *Store) collect(ctx context.Context) {
	if s.gc == 0 {
		return
	}
	s.mu.Lock()
	now := s.now()
	if !s.lastGC.IsZero() && now.Sub(s.lastGC) < s.gc {
		s.mu.Unlock()
		return
	}
	s.lastGC = now
	s.mu.Unlock()
	if _, err := s.db.ExecContext(ctx, sqlGCSessions, s.group, s.gc.Milliseconds()); err != nil {
		s.logger.Warn("postgres: deleting expired session rows failed", "group", s.group, "err", err)
	}
}

// inTx runs f in a READ COMMITTED transaction and commits it when f returns nil; otherwise it
// rolls the transaction back and returns f's error.
func (s *Store) inTx(ctx context.Context, f func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("postgres: begin: %w", err)
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: commit: %w", err)
	}
	return nil
}
