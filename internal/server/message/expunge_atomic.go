package message

import (
	"database/sql"
	"fmt"
)

// ExpungeResult is the committed outcome of one EXPUNGE operation.
type ExpungeResult struct {
	Events       []string // "* N EXPUNGE" lines with adjusted sequence numbers
	Deleted      int      // number of messages removed
	MessageCount int      // mailbox count after expunge (session cache refresh)
	RecentCount  int      // \Recent count after expunge (session cache refresh)
}

// ApplyExpunge atomically removes all messages carrying the \Deleted flag
// from the mailbox. The sequence numbers reported in the EXPUNGE events use
// the RFC 3501 adjustment (each removal shifts later messages down): events
// are computed from the pre-delete ordering and the whole deletion commits
// in one transaction. On error nothing is deleted and no events are returned.
func ApplyExpunge(userDB *sql.DB, mailboxID int64) (*ExpungeResult, error) {
	tx, err := userDB.Begin()
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Full pre-delete ordering so each row's original sequence number is known.
	targets, err := loadStoreTargets(tx, mailboxID)
	if err != nil {
		return nil, fmt.Errorf("load mailbox messages: %w", err)
	}
	seqOfRow := make(map[int64]int, len(targets))
	for _, t := range targets {
		seqOfRow[t.rowID] = t.seqNum
	}

	// Rows marked \Deleted, in UID (sequence) order.
	deletedRows, err := tx.Query(`
		SELECT id FROM message_mailbox
		WHERE mailbox_id = ? AND flags LIKE '%\Deleted%'
		ORDER BY uid ASC
	`, mailboxID)
	if err != nil {
		return nil, fmt.Errorf("query \\Deleted messages: %w", err)
	}
	var deletedRowIDs []int64
	for deletedRows.Next() {
		var rowID int64
		if err := deletedRows.Scan(&rowID); err != nil {
			_ = deletedRows.Close()
			return nil, err
		}
		deletedRowIDs = append(deletedRowIDs, rowID)
	}
	if err := deletedRows.Err(); err != nil {
		_ = deletedRows.Close()
		return nil, err
	}
	_ = deletedRows.Close()

	result := &ExpungeResult{}
	deletedCount := 0
	for _, rowID := range deletedRowIDs {
		originalSeq := seqOfRow[rowID]
		// Adjust for removals earlier in this same EXPUNGE: each deletion
		// shifts every following sequence number down by one.
		adjustedSeq := originalSeq - deletedCount
		result.Events = append(result.Events, fmt.Sprintf("* %d EXPUNGE", adjustedSeq))
		deletedCount++
	}
	result.Deleted = deletedCount

	if deletedCount > 0 {
		if _, err := tx.Exec(`
			DELETE FROM message_mailbox
			WHERE mailbox_id = ? AND flags LIKE '%\Deleted%'
		`, mailboxID); err != nil {
			return nil, fmt.Errorf("delete \\Deleted messages: %w", err)
		}
	}

	count, recent, err := countMailboxStateTx(tx, mailboxID)
	if err != nil {
		return nil, err
	}
	result.MessageCount = count
	result.RecentCount = recent

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit EXPUNGE transaction: %w", err)
	}
	committed = true
	return result, nil
}
