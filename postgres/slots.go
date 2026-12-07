// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/hmdsefi/tenure"
)

// Slots (PGS-400 to PGS-430).
//
// The group's slot count is its tenure_slot_counts row, 0 when there is none, and a slot record
// is a tenure_slots row naming its holder, '' for none. A holder counts only while its session
// row is live. ClaimSlot runs behind the count row's lock, so claims of one group never race;
// ReleaseSlot and CloseSession only clear holders, which frees slots and takes none. Slot rows
// are never deleted.

var _ tenure.SlotStore = (*Store)(nil)

// sqlSetSlots sets the group's slot count (PGS-400).
const sqlSetSlots = `INSERT INTO tenure_slot_counts (grp, slots) VALUES ($1, $2)
ON CONFLICT (grp) DO UPDATE SET slots = EXCLUDED.slots`

// sqlLockSlotCount reads and locks the slot count, step 1 of PGS-410.
const sqlLockSlotCount = `SELECT slots FROM tenure_slot_counts WHERE grp = $1 FOR UPDATE`

// sqlLockOwnSession reads and share-locks the caller's session row, step 2 of PGS-410.
const sqlLockOwnSession = `SELECT expires_at > now() FROM tenure_sessions
WHERE grp = $1 AND holder = $2 FOR SHARE`

// sqlOwnSlots lists the caller's slot records, step 3 of PGS-410.
const sqlOwnSlots = `SELECT slot FROM tenure_slots WHERE grp = $1 AND holder = $2 ORDER BY slot`

// sqlHeldSlots lists the slot records below the count $2 whose holder has a session row,
// share-locking those rows, and whether each is live, step 4 of PGS-410.
const sqlHeldSlots = `SELECT s.slot, x.expires_at > now()
FROM tenure_slots s
JOIN tenure_sessions x ON x.grp = s.grp AND x.holder = s.holder
WHERE s.grp = $1 AND s.slot < $2 AND s.holder <> ''
ORDER BY s.slot
FOR SHARE OF x`

// sqlClaimSlot writes the caller into the slot record, step 5 of PGS-410.
const sqlClaimSlot = `INSERT INTO tenure_slots (grp, slot, holder) VALUES ($1, $2, $3)
ON CONFLICT (grp, slot) DO UPDATE SET holder = EXCLUDED.holder`

// sqlReleaseSlot clears the slot's holder when it is $3 (PGS-420).
const sqlReleaseSlot = `UPDATE tenure_slots SET holder = '' WHERE grp = $1 AND slot = $2 AND holder = $3`

// sqlSlots reads the slot count and the live holders of the slots below it (PGS-430).
const sqlSlots = `SELECT c.slots, h.slot, h.holder
FROM tenure_slot_counts c
LEFT JOIN (
    SELECT s.grp, s.slot, s.holder
    FROM tenure_slots s
    JOIN tenure_sessions x ON x.grp = s.grp AND x.holder = s.holder AND x.expires_at > now()
) h ON h.grp = c.grp AND h.slot < c.slots
WHERE c.grp = $1`

// noSlotError returns ClaimSlot's error when no slot is free or the holder's slot is retired.
func noSlotError(count int) error {
	return fmt.Errorf("postgres: no free slot among %d: %w", count, tenure.ErrNoSlot)
}

// SetSlots sets the group's slot count, 0 to 10000, with one statement. It changes no slot
// record, so the holder of a slot at or above the new count keeps it until the slot is released
// or the holder's session is closed.
func (s *Store) SetSlots(ctx context.Context, count int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := countDetail(count); d != "" {
		return argError("SetSlots", "slot count", count, d)
	}
	if _, err := s.db.ExecContext(ctx, sqlSetSlots, s.group, count); err != nil {
		return fmt.Errorf("postgres: SetSlots: %w", err)
	}
	return nil
}

// ClaimSlot returns the lowest slot below the count that holder holds, without writing. When
// holder holds no slot below the count but one at or above it, or no slot below the count is
// free, it returns -1 and an error matching tenure.ErrNoSlot. Otherwise it claims the lowest free
// slot: one with no record, no holder, or a holder whose session row is missing or has expired by
// now() of the database. It needs the live session of holder; otherwise it returns -1 and an
// error matching tenure.ErrSessionLost, and holder's session counts as ended in the Store from
// then on.
//
// It decides in one READ COMMITTED transaction behind the lock of the group's slot count, so the
// claims of a group never race. The session rows it decides on stay share-locked until it
// commits.
func (s *Store) ClaimSlot(ctx context.Context, holder string) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if s.err != nil {
		return -1, s.err
	}
	if d := holderDetail(holder); d != "" {
		return -1, argError("ClaimSlot", "holder", holder, d)
	}
	if st := s.state(holder); st != nil && st.ended {
		return -1, endedError(holder)
	}
	slot := -1
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var err error
		slot, err = s.claimSlot(ctx, tx, holder)
		return err
	})
	if err != nil {
		if errors.Is(err, tenure.ErrSessionLost) {
			s.end(holder)
		}
		return -1, err
	}
	return slot, nil
}

// claimSlot runs PGS-410's five steps in tx.
func (s *Store) claimSlot(ctx context.Context, tx *sql.Tx, holder string) (int, error) {
	// Step 1: the slot count, locked.
	count := 0
	err := tx.QueryRowContext(ctx, sqlLockSlotCount, s.group).Scan(&count)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	}

	// Step 2: the caller's session row, share-locked.
	var live bool
	err = tx.QueryRowContext(ctx, sqlLockOwnSession, s.group, holder).Scan(&live)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return -1, lostError(holder, "session row not found")
	case err != nil:
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	case !live:
		return -1, lostError(holder, "session expired")
	}

	// Step 3: the caller's own slots.
	own, err := querySlots(ctx, tx, sqlOwnSlots, s.group, holder)
	if err != nil {
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	}
	if len(own) > 0 {
		if own[0] < count {
			return own[0], nil
		}
		return -1, noSlotError(count)
	}

	// Step 4: the slots below the count with a live holder, their session rows share-locked.
	rows, err := tx.QueryContext(ctx, sqlHeldSlots, s.group, count)
	if err != nil {
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	}
	taken := map[int]bool{}
	for rows.Next() {
		var n int
		var l bool
		if err := rows.Scan(&n, &l); err != nil {
			_ = rows.Close()
			return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
		}
		taken[n] = taken[n] || l
	}
	if err := rows.Err(); err != nil {
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	}
	free := -1
	for n := range count {
		if !taken[n] {
			free = n
			break
		}
	}
	if free < 0 {
		return -1, noSlotError(count)
	}

	// Step 5: the claim.
	if _, err := tx.ExecContext(ctx, sqlClaimSlot, s.group, free, holder); err != nil {
		return -1, fmt.Errorf("postgres: ClaimSlot: %w", err)
	}
	return free, nil
}

// querySlots runs query, which selects one slot column, and returns the slots.
func querySlots(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]int, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []int
	for rows.Next() {
		var n int
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// ReleaseSlot clears the slot's holder when the slot record names holder, with one statement.
// Any other record, or none, is left as it is, and ReleaseSlot still returns nil. It does not
// look at the session of holder.
func (s *Store) ReleaseSlot(ctx context.Context, holder string, slot int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.err != nil {
		return s.err
	}
	if d := holderDetail(holder); d != "" {
		return argError("ReleaseSlot", "holder", holder, d)
	}
	if d := slotDetail(slot); d != "" {
		return argError("ReleaseSlot", "slot", slot, d)
	}
	if _, err := s.db.ExecContext(ctx, sqlReleaseSlot, s.group, slot, holder); err != nil {
		return fmt.Errorf("postgres: ReleaseSlot: %w", err)
	}
	return nil
}

// Slots returns the slot count and one entry per slot below it: the holder of the slot while its
// session row is live by now() of the database, else "". When the count is 0 it returns 0, nil,
// nil. It reads with one statement.
func (s *Store) Slots(ctx context.Context) (count int, holders []string, err error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if s.err != nil {
		return 0, nil, s.err
	}
	rows, err := s.db.QueryContext(ctx, sqlSlots, s.group)
	if err != nil {
		return 0, nil, fmt.Errorf("postgres: Slots: %w", err)
	}
	defer func() { _ = rows.Close() }()
	held := map[int]string{}
	for rows.Next() {
		var slot sql.NullInt64
		var holder sql.NullString
		if err := rows.Scan(&count, &slot, &holder); err != nil {
			return 0, nil, fmt.Errorf("postgres: Slots: %w", err)
		}
		if slot.Valid && holder.Valid {
			held[int(slot.Int64)] = holder.String
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("postgres: Slots: %w", err)
	}
	if count <= 0 {
		return 0, nil, nil
	}
	holders = make([]string, count)
	for n, h := range held {
		if n < count {
			holders[n] = h
		}
	}
	return count, holders, nil
}
