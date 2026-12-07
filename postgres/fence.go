// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/hmdsefi/tenure"
)

// Fences (PGS-600 to PGS-650).
//
// A fence is a tenure_fences row, keyed by space and shard, that holds the highest term raised
// for the shard. Fence raises it with one upsert, which keeps the greater term, so nothing in
// this package deletes or lowers a fence (PGS-630). The upsert's row lock holds until the
// caller's transaction ends, and Check share-locks the row, so a raise waits for every open
// Check transaction of the shard, and every later Check waits for the raise (PGS-610). With
// UseShardTable both read the shard's record in tenure_shards instead, under a share lock that
// makes Acquire's FOR UPDATE wait (PGS-640).

// sqlRaiseFence inserts the fence of shard $2 of space $1 at term $3, or raises it to $3,
// keeping the greater term, and returns the fence's term (PGS-600). Its isolation guard makes it
// return no row, and write nothing, outside READ COMMITTED.
const sqlRaiseFence = `INSERT INTO tenure_fences (space, shard, term)
SELECT $1::text, $2::bigint, $3::bigint WHERE current_setting('transaction_isolation') = 'read committed'
ON CONFLICT (space, shard) DO UPDATE SET term = GREATEST(tenure_fences.term, EXCLUDED.term)
RETURNING term`

// sqlCheckFence share-locks the fence of shard $2 of space $1 and reads its term (PGS-620).
const sqlCheckFence = `SELECT term FROM tenure_fences WHERE space = $1 AND shard = $2 FOR SHARE`

// sqlCheckRecord share-locks the shard record of group $1 and reads its term (PGS-640).
const sqlCheckRecord = `SELECT term FROM tenure_shards WHERE grp = $1 AND space = $2 AND shard = $3 FOR SHARE`

// fenceConfig is what the FenceOptions of a call set, and the shard's term as a bigint.
type fenceConfig struct {
	// shardTable is set by UseShardTable, whose group is group.
	shardTable bool
	group      string

	// term is the shard's term, which fenceArgs checked to be 1 to math.MaxInt64.
	term int64
}

// fenceArgs checks the arguments of Fence or Check (method) in PGS-600's order, after the
// context, and returns the options' configuration with the shard's term. The group of
// UseShardTable is checked right after the nil checks, before the shard's fields. No statement
// runs.
func fenceArgs(ctx context.Context, method string, tx *sql.Tx, shard *tenure.Shard, opts []FenceOption) (fenceConfig, error) {
	var c fenceConfig
	if err := ctx.Err(); err != nil {
		return c, err
	}
	switch {
	case tx == nil:
		return c, fmt.Errorf("postgres: %s: nil transaction", method)
	case shard == nil:
		return c, fmt.Errorf("postgres: %s: nil shard", method)
	}
	for _, o := range opts {
		if o.apply != nil {
			o.apply(&c)
		}
	}
	if c.shardTable {
		if d := nameDetail(c.group); d != "" {
			return c, argError(method, "group", c.group, d)
		}
	}
	if d := termDetail(shard.Term); d != "" {
		return c, argError(method, "term", shard.Term, d)
	}
	if shard.Term > math.MaxInt64 {
		return c, argError(method, "term", shard.Term, "is above "+strconv.FormatInt(math.MaxInt64, 10))
	}
	c.term = int64(shard.Term)
	if d := shardDetail(shard.ID); d != "" {
		return c, argError(method, "shard", shard.ID, d)
	}
	if d := spaceDetail(shard.Space); d != "" {
		return c, argError(method, "space", shard.Space, d)
	}
	return c, nil
}

// fencedError returns the error of a fence, or a shard record, at term got for shard, whose
// term is another (PGS-600, PGS-620).
func fencedError(shard *tenure.Shard, got int64) error {
	return fmt.Errorf("postgres: fence of %s/%d is at term %d, not %d: %w", shard.Space, shard.ID, got, shard.Term, tenure.ErrNotOwner)
}

// Fence raises the fence of shard to shard.Term within tx, the transaction in which the shard's
// new owner reads the shard's state: call it in that transaction before the first read. It
// inserts the shard's row of tenure_fences at shard.Term, or raises the row to shard.Term, with
// one statement, and never lowers it. When the fence is already at a higher term, Fence returns
// an error matching tenure.ErrNotOwner: a newer owner holds the shard, and the transaction must
// be rolled back.
//
// tx must be a READ COMMITTED transaction, so that the reads after Fence see every write that a
// transaction holding the fence committed while Fence waited for it; otherwise Fence writes
// nothing and returns an error. The fence's row stays locked until tx ends, so the shard's
// writers wait in Check until then, and Fence waits for every open transaction that passed
// Check.
//
// With UseShardTable, Fence works as Check with that option does.
//
// Fence checks its arguments first, with no statement: the context, then tx and shard, which
// must not be nil, the group of UseShardTable, the term, which must be 1 to math.MaxInt64, the
// shard's ID, which must not be negative, and the shard's space, which must be a valid space
// name. A database error is returned wrapped.
func Fence(ctx context.Context, tx *sql.Tx, shard *tenure.Shard, opts ...FenceOption) error {
	c, err := fenceArgs(ctx, "Fence", tx, shard, opts)
	if err != nil {
		return err
	}
	if c.shardTable {
		return checkRecord(ctx, "Fence", tx, shard, c)
	}
	var got int64
	err = tx.QueryRowContext(ctx, sqlRaiseFence, shard.Space, shard.ID, c.term).Scan(&got)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return errors.New("postgres: Fence needs a READ COMMITTED transaction")
	case err != nil:
		return fmt.Errorf("postgres: Fence: %w", err)
	case got > c.term:
		return fencedError(shard, got)
	}
	return nil
}

// Check makes sure, within tx, that the fence of shard is at shard.Term: call it in every
// transaction that writes the shard's state, before it commits. It share-locks the shard's row
// of tenure_fences until tx ends, so a raise by a newer owner waits until then, and returns an
// error matching tenure.ErrNotOwner unless the row holds shard.Term; a missing row counts as
// term 0. On that error the transaction must be rolled back. Any isolation level works.
//
// With UseShardTable, Check share-locks the shard's record in tenure_shards instead, so a
// takeover of the shard waits until tx ends, and fails unless the record holds shard.Term; a
// missing record counts as term 0.
//
// Check checks its arguments as Fence does, with no statement. A database error is returned
// wrapped.
func Check(ctx context.Context, tx *sql.Tx, shard *tenure.Shard, opts ...FenceOption) error {
	c, err := fenceArgs(ctx, "Check", tx, shard, opts)
	if err != nil {
		return err
	}
	if c.shardTable {
		return checkRecord(ctx, "Check", tx, shard, c)
	}
	return checkTerm(tx.QueryRowContext(ctx, sqlCheckFence, shard.Space, shard.ID), "Check", shard, c.term)
}

// checkRecord is Fence and Check with UseShardTable (PGS-640).
func checkRecord(ctx context.Context, method string, tx *sql.Tx, shard *tenure.Shard, c fenceConfig) error {
	return checkTerm(tx.QueryRowContext(ctx, sqlCheckRecord, c.group, shard.Space, shard.ID), method, shard, c.term)
}

// checkTerm reads the term of row, 0 when there is none, and fails unless it is term, the
// shard's.
func checkTerm(row *sql.Row, method string, shard *tenure.Shard, term int64) error {
	var got int64
	err := row.Scan(&got)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		got = 0
	case err != nil:
		return fmt.Errorf("postgres: %s: %w", method, err)
	}
	if got != term {
		return fencedError(shard, got)
	}
	return nil
}
