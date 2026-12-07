package message

import (
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// StoreResult is the committed outcome of one atomic sequence STORE batch.
// Protocol events (untagged FETCH/EXPUNGE lines) are collected while the
// transaction runs and are only emitted to the client after the commit
// succeeds, so a failed batch never produces partially applied notifications.
type StoreResult struct {
	Events       []string
	MessageCount int // Mailbox row count after the batch (session cache refresh)
	RecentCount  int // \Recent count after the batch (session cache refresh)
}

// storeTarget is one resolved row of message_mailbox inside the selected
// mailbox, addressed by its current sequence number (UID order).
type storeTarget struct {
	rowID        int64 // message_mailbox.id (primary key)
	messageID    int64
	uid          int64
	seqNum       int
	flags        string
	internalDate string
}

// ExpandStoreSequenceSet expands an IMAP sequence set against a mailbox that
// currently holds totalMessages messages. Unlike the lenient parser used for
// read-only commands, every explicit numeric reference must be in range so
// that a malformed/over-large batch can be rejected atomically before any
// write happens. "*" expands to the highest sequence number. Duplicate
// references are de-duplicated while preserving ascending processing order.
func ExpandStoreSequenceSet(sequenceSet string, totalMessages int) ([]int, error) {
	if strings.TrimSpace(sequenceSet) == "" {
		return nil, fmt.Errorf("empty sequence set")
	}
	if totalMessages == 0 {
		return nil, fmt.Errorf("mailbox has no messages")
	}

	// "*" means the highest sequence number in the mailbox.
	expanded := strings.ReplaceAll(sequenceSet, "*", strconv.Itoa(totalMessages))

	var sequences []int
	for _, part := range strings.Split(expanded, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("invalid sequence set %q: empty element", sequenceSet)
		}

		if strings.Contains(part, ":") {
			rangeParts := strings.Split(part, ":")
			if len(rangeParts) != 2 || rangeParts[0] == "" || rangeParts[1] == "" {
				return nil, fmt.Errorf("invalid sequence range %q", part)
			}
			start, err1 := strconv.Atoi(strings.TrimSpace(rangeParts[0]))
			end, err2 := strconv.Atoi(strings.TrimSpace(rangeParts[1]))
			if err1 != nil || err2 != nil || start <= 0 || end <= 0 {
				return nil, fmt.Errorf("invalid sequence range %q", part)
			}
			if start > end {
				start, end = end, start
			}
			if start > totalMessages || end > totalMessages {
				return nil, fmt.Errorf("sequence range %s is out of range for mailbox with %d messages", part, totalMessages)
			}
			for i := start; i <= end; i++ {
				sequences = append(sequences, i)
			}
			continue
		}

		num, err := strconv.Atoi(part)
		if err != nil || num <= 0 {
			return nil, fmt.Errorf("invalid sequence number %q", part)
		}
		if num > totalMessages {
			return nil, fmt.Errorf("sequence number %d is out of range for mailbox with %d messages", num, totalMessages)
		}
		sequences = append(sequences, num)
	}

	if len(sequences) == 0 {
		return nil, fmt.Errorf("sequence set %q resolved to no messages", sequenceSet)
	}
	return sequences, nil
}

// loadStoreTargets loads every message in the mailbox with its sequence
// number (ROW_NUMBER over UID order), using the supplied transaction so the
// whole batch sees one consistent snapshot.
func loadStoreTargets(tx *sql.Tx, mailboxID int64) ([]storeTarget, error) {
	rows, err := tx.Query(`
		SELECT mm.id, mm.message_id, mm.uid, COALESCE(mm.flags, ''), mm.internal_date,
		       ROW_NUMBER() OVER (ORDER BY mm.uid ASC) AS seq_num
		FROM message_mailbox mm
		WHERE mm.mailbox_id = ?
		ORDER BY mm.uid ASC
	`, mailboxID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var targets []storeTarget
	for rows.Next() {
		var t storeTarget
		var internalDate string
		if err := rows.Scan(&t.rowID, &t.messageID, &t.uid, &t.flags, &internalDate, &t.seqNum); err != nil {
			return nil, err
		}
		t.internalDate = internalDate
		targets = append(targets, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return targets, nil
}

// ApplySequenceStore applies one STORE flag operation to every message named
// by sequenceSet in a single transaction. The entire batch — flag updates
// and any Junk/NonJunk triggered cross-mailbox moves — commits together or
// rolls back together. On error the returned error carries a clear reason
// and the database is left exactly as before the call.
func ApplySequenceStore(userDB *sql.DB, mailboxID int64, sequenceSet, dataItem string, silent bool, newFlags []string) (*StoreResult, error) {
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

	targets, err := loadStoreTargets(tx, mailboxID)
	if err != nil {
		return nil, fmt.Errorf("load messages in mailbox %d: %w", mailboxID, err)
	}
	bySeq := make(map[int]storeTarget, len(targets))
	for _, t := range targets {
		bySeq[t.seqNum] = t
	}

	sequences, err := ExpandStoreSequenceSet(sequenceSet, len(targets))
	if err != nil {
		return nil, err
	}

	// Resolve and de-duplicate every requested sequence before mutating
	// anything. A missing row here means a concurrent change or an
	// out-of-range reference; abort with NO and leave all flags untouched.
	ordered := make([]int, 0, len(sequences))
	seen := make(map[int]bool, len(sequences))
	for _, seq := range sequences {
		if seen[seq] {
			continue
		}
		seen[seq] = true
		if _, ok := bySeq[seq]; !ok {
			return nil, fmt.Errorf("sequence number %d is out of range for mailbox with %d messages", seq, len(targets))
		}
		ordered = append(ordered, seq)
	}
	sort.Ints(ordered)

	result := &StoreResult{}
	removedEarlier := 0 // messages of this batch already moved out (sequence shift)

	for _, seq := range ordered {
		target := bySeq[seq]
		updatedFlags := CalculateNewFlags(target.flags, newFlags, dataItem)

		currentSet := parseFlagsToSet(target.flags)
		updatedSet := parseFlagsToSet(updatedFlags)
		junkAdded := !currentSet["Junk"] && updatedSet["Junk"]
		nonJunkAdded := !currentSet["NonJunk"] && updatedSet["NonJunk"]

		switch {
		case junkAdded:
			// Junk/NonJunk are mutually exclusive; drop the opposite flag.
			flagsStr := flagSetToString(removeFlagFromSet(updatedSet, "NonJunk"))
			moved, moveErr := moveTargetWithinTx(tx, target, mailboxID, "Spam", flagsStr, &mailboxID)
			if moveErr != nil {
				return nil, fmt.Errorf("auto-move message %d to Spam (Junk): %w", target.messageID, moveErr)
			}
			if moved {
				if !silent {
					result.Events = append(result.Events, fmt.Sprintf("* %d EXPUNGE", seq-removedEarlier))
				}
				removedEarlier++
			} else {
				// Already in Spam: the move was a no-op; persist the flags in place.
				if err := updateTargetFlagsTx(tx, target.rowID, flagsStr); err != nil {
					return nil, fmt.Errorf("update flags for message %d: %w", target.messageID, err)
				}
				if !silent {
					result.Events = append(result.Events, formatFetchEvent(seq-removedEarlier, flagsStr))
				}
			}

		case nonJunkAdded:
			flagsStr := flagSetToString(removeFlagFromSet(updatedSet, "Junk"))
			destName := resolveNonJunkDestinationTx(tx, target.rowID)
			moved, moveErr := moveTargetWithinTx(tx, target, mailboxID, destName, flagsStr, nil)
			if moveErr != nil {
				return nil, fmt.Errorf("auto-move message %d to %s (NonJunk): %w", target.messageID, destName, moveErr)
			}
			if moved {
				if !silent {
					result.Events = append(result.Events, fmt.Sprintf("* %d EXPUNGE", seq-removedEarlier))
				}
				removedEarlier++
			} else {
				if err := updateTargetFlagsTx(tx, target.rowID, flagsStr); err != nil {
					return nil, fmt.Errorf("update flags for message %d: %w", target.messageID, err)
				}
				if !silent {
					result.Events = append(result.Events, formatFetchEvent(seq-removedEarlier, flagsStr))
				}
			}

		default:
			if err := updateTargetFlagsTx(tx, target.rowID, updatedFlags); err != nil {
				return nil, fmt.Errorf("update flags for message %d (sequence %d): %w", target.messageID, seq, err)
			}
			if !silent {
				result.Events = append(result.Events, formatFetchEvent(seq-removedEarlier, updatedFlags))
			}
		}
	}

	// Refresh counters from the state the transaction is about to commit so
	// the session cache (NOOP/IDLE and the next SELECT baseline) never shows
	// a stale count after a batch that moved messages.
	count, recent, err := countMailboxStateTx(tx, mailboxID)
	if err != nil {
		return nil, err
	}
	result.MessageCount = count
	result.RecentCount = recent

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit STORE batch: %w", err)
	}
	committed = true
	return result, nil
}

func updateTargetFlagsTx(tx *sql.Tx, rowID int64, flags string) error {
	_, err := tx.Exec(`UPDATE message_mailbox SET flags = ? WHERE id = ?`, flags, rowID)
	return err
}

func formatFetchEvent(seqNum int, flags string) string {
	flagsFormatted := "()"
	if flags != "" {
		flagsFormatted = fmt.Sprintf("(%s)", flags)
	}
	return fmt.Sprintf("* %d FETCH (FLAGS %s)", seqNum, flagsFormatted)
}

func countMailboxStateTx(tx *sql.Tx, mailboxID int64) (count int, recent int, err error) {
	if err = tx.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, mailboxID).Scan(&count); err != nil {
		return 0, 0, fmt.Errorf("count messages: %w", err)
	}
	if err = tx.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ? AND flags LIKE '%\Recent%'`, mailboxID).Scan(&recent); err != nil {
		return 0, 0, fmt.Errorf("count recent: %w", err)
	}
	return count, recent, nil
}

// resolveNonJunkDestinationTx determines where a NonJunk-marked message
// should be restored: the mailbox it was moved from (recorded in
// previous_mailbox_id) when that mailbox still exists, otherwise INBOX.
func resolveNonJunkDestinationTx(tx *sql.Tx, rowID int64) string {
	var previousMailboxID sql.NullInt64
	if err := tx.QueryRow(`SELECT previous_mailbox_id FROM message_mailbox WHERE id = ?`, rowID).Scan(&previousMailboxID); err != nil {
		return "INBOX"
	}
	if !previousMailboxID.Valid {
		return "INBOX"
	}
	var name string
	if err := tx.QueryRow(`SELECT name FROM mailboxes WHERE id = ?`, previousMailboxID.Int64).Scan(&name); err != nil {
		return "INBOX"
	}
	return name
}

// moveTargetWithinTx moves one message_mailbox row from sourceMailboxID to
// destMailboxName inside the caller's transaction. The destination row gets
// the given (already cleaned) flags and UID assigned after the current max.
// It returns moved=false when the message already lives in the destination
// mailbox (no row changes).
func moveTargetWithinTx(tx *sql.Tx, target storeTarget, sourceMailboxID int64, destMailboxName, flags string, previousMailboxID *int64) (bool, error) {
	var destMailboxID int64
	if err := tx.QueryRow(`SELECT id FROM mailboxes WHERE name = ?`, destMailboxName).Scan(&destMailboxID); err != nil {
		return false, fmt.Errorf("destination mailbox %q not found: %w", destMailboxName, err)
	}

	if sourceMailboxID == destMailboxID {
		return false, nil
	}

	var nextUID int64
	if err := tx.QueryRow(`
		SELECT COALESCE(MAX(uid), 0) + 1 FROM message_mailbox WHERE mailbox_id = ?
	`, destMailboxID).Scan(&nextUID); err != nil {
		return false, fmt.Errorf("allocate destination UID: %w", err)
	}

	if _, err := tx.Exec(`
		INSERT INTO message_mailbox (message_id, mailbox_id, uid, flags, internal_date, previous_mailbox_id)
		VALUES (?, ?, ?, ?, ?, ?)
	`, target.messageID, destMailboxID, nextUID, flags, target.internalDate, previousMailboxID); err != nil {
		return false, fmt.Errorf("insert into destination mailbox %q: %w", destMailboxName, err)
	}

	if _, err := tx.Exec(`DELETE FROM message_mailbox WHERE id = ?`, target.rowID); err != nil {
		return false, fmt.Errorf("remove row %d from source mailbox: %w", target.rowID, err)
	}

	return true, nil
}
