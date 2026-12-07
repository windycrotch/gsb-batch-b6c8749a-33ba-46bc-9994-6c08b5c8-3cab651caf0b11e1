package selection

import (
	"database/sql"
	"fmt"
	"log"
	"net"
	"strings"

	"raven/internal/blobstorage"
	"raven/internal/db"
	"raven/internal/models"
)

// ServerDeps defines the dependencies that selection handlers need from the server
type ServerDeps interface {
	SendResponse(conn net.Conn, response string)
	GetUserDB(email string) (*sql.DB, error)
	GetS3Storage() *blobstorage.S3BlobStorage
}

func resolveStateEmail(state *models.ClientState) string {
	if state.Email != "" {
		return state.Email
	}
	if state.Username == "" {
		return ""
	}
	if strings.Contains(state.Username, "@") {
		return state.Username
	}
	return state.Username + "@localhost"
}

// ===== SELECT / EXAMINE =====

func HandleSelect(deps ServerDeps, conn net.Conn, tag string, parts []string, state *models.ClientState) {
	if !state.Authenticated {
		deps.SendResponse(conn, fmt.Sprintf("%s NO Please authenticate first", tag))
		return
	}

	if len(parts) < 3 {
		cmd := strings.ToUpper(parts[1])
		deps.SendResponse(conn, fmt.Sprintf("%s BAD %s requires folder name", tag, cmd))
		return
	}

	folder := strings.Trim(parts[2], "\"")
	state.SelectedFolder = folder
	stateEmail := resolveStateEmail(state)

	var targetDB *sql.DB

	// RFC 3501: INBOX is case-insensitive - normalize all variants to "INBOX"
	normalizeInbox := func(name string) string {
		if strings.EqualFold(name, "INBOX") {
			return "INBOX"
		}
		return name
	}

	// Regular user mailbox
	var err error
	targetDB, err = deps.GetUserDB(stateEmail)
	if err != nil {
		deps.SendResponse(conn, fmt.Sprintf("%s NO Database error", tag))
		return
	}

	// Get mailbox ID using new schema
	mailboxID, err := db.GetMailboxByNamePerUser(targetDB, normalizeInbox(folder))
	if err != nil {
		deps.SendResponse(conn, fmt.Sprintf("%s NO [TRYCREATE] Mailbox does not exist", tag))
		return
	}

	state.SelectedMailboxID = mailboxID

	// Get mailbox info (UID validity and next UID)
	uidValidity, uidNext, err := db.GetMailboxInfoPerUser(targetDB, mailboxID)
	if err != nil {
		deps.SendResponse(conn, fmt.Sprintf("%s NO Server error: cannot get mailbox info", tag))
		return
	}

	state.UIDValidity = uidValidity
	state.UIDNext = uidNext

	// Get message count using new schema
	count, err := db.GetMessageCountPerUser(targetDB, mailboxID)
	if err != nil {
		count = 0
	}

	// Get recent count using the actual \Recent flag, not unseen messages.
	recent, err := db.GetRecentCountPerUser(targetDB, mailboxID)
	if err != nil {
		recent = 0
	}

	// Get the first unseen message sequence number (RFC 3501 requirement)
	var unseenSeqNum int
	query := `
		SELECT seq_num FROM (
			SELECT ROW_NUMBER() OVER (ORDER BY uid ASC) as seq_num, flags
			FROM message_mailbox
			WHERE mailbox_id = ?
		) WHERE flags IS NULL OR flags NOT LIKE '%\Seen%'
		ORDER BY seq_num ASC
		LIMIT 1
	`
	err = targetDB.QueryRow(query, mailboxID).Scan(&unseenSeqNum)
	hasUnseen := (err == nil && unseenSeqNum > 0)

	// Initialize state tracking for NOOP and other commands
	state.LastMessageCount = count
	state.LastRecentCount = recent

	// Determine if this is SELECT or EXAMINE
	cmd := strings.ToUpper(parts[1])
	isExamine := (cmd == "EXAMINE")

	// Carry the access mode on the selection state so every later write
	// command can enforce it: EXAMINE is read-only, SELECT is read-write.
	state.SelectedReadOnly = isExamine

	// Send REQUIRED untagged responses in the correct order per RFC 3501
	// For SELECT: FLAGS, EXISTS, RECENT
	// For EXAMINE: EXISTS, RECENT, then FLAGS (per RFC 3501 example)
	if !isExamine {
		deps.SendResponse(conn, "* FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)")
	}
	deps.SendResponse(conn, fmt.Sprintf("* %d EXISTS", count))
	deps.SendResponse(conn, fmt.Sprintf("* %d RECENT", recent))

	// Send REQUIRED OK untagged responses
	if hasUnseen {
		deps.SendResponse(conn, fmt.Sprintf("* OK [UNSEEN %d] Message %d is first unseen", unseenSeqNum, unseenSeqNum))
	}
	deps.SendResponse(conn, fmt.Sprintf("* OK [UIDVALIDITY %d] UIDs valid", uidValidity))
	deps.SendResponse(conn, fmt.Sprintf("* OK [UIDNEXT %d] Predicted next UID", uidNext))

	// FLAGS for EXAMINE comes after OK untagged responses
	if isExamine {
		deps.SendResponse(conn, "* FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)")
	}

	// PERMANENTFLAGS: Empty for EXAMINE (read-only), full for SELECT
	if isExamine {
		deps.SendResponse(conn, "* OK [PERMANENTFLAGS ()] No permanent flags permitted")
	} else {
		deps.SendResponse(conn, "* OK [PERMANENTFLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft \\*)] Limited")
	}

	// Send tagged completion response
	if cmd == "SELECT" {
		deps.SendResponse(conn, fmt.Sprintf("%s OK [READ-WRITE] SELECT completed", tag))
	} else {
		deps.SendResponse(conn, fmt.Sprintf("%s OK [READ-ONLY] EXAMINE completed", tag))
	}
}

// ===== CLOSE =====

func HandleClose(deps ServerDeps, conn net.Conn, tag string, state *models.ClientState) {
	// CLOSE command requires authentication
	if !state.Authenticated {
		deps.SendResponse(conn, fmt.Sprintf("%s NO Please authenticate first", tag))
		return
	}

	// CLOSE command requires a selected mailbox (Selected state)
	// Per RFC 3501: CLOSE is only valid in Selected state
	if state.SelectedMailboxID == 0 {
		deps.SendResponse(conn, fmt.Sprintf("%s NO No mailbox selected", tag))
		return
	}

	mailboxID := state.SelectedMailboxID
	readOnly := state.SelectedReadOnly

	// Get user database
	userDB, err := deps.GetUserDB(resolveStateEmail(state))
	if err != nil {
		// Keep the selection so the session state still matches the database;
		// report the failure instead of silently dropping the selection.
		deps.SendResponse(conn, fmt.Sprintf("%s NO CLOSE failed: database error: %v", tag, err))
		return
	}

	// Per RFC 3501 §6.4.2: CLOSE permanently removes all messages with the
	// \Deleted flag from the currently selected mailbox and returns to the
	// authenticated state. No untagged EXPUNGE responses are sent (unlike
	// the EXPUNGE command).
	//
	// A mailbox opened with EXAMINE is read-only: CLOSE must not remove any
	// message, but it still returns the connection to the authenticated
	// state with a tagged OK.
	if !readOnly {
		// Delete all \Deleted messages in one atomic transaction so the
		// database can never be left with a partially closed mailbox.
		if err := expungeDeletedMessagesTx(userDB, mailboxID); err != nil {
			log.Printf("CLOSE failed to expunge mailbox %d: %v", mailboxID, err)
			// Keep selection and cached counts intact on failure so the
			// client can retry and session state stays consistent with DB.
			deps.SendResponse(conn, fmt.Sprintf("%s NO CLOSE failed: %v", tag, err))
			return
		}
	}

	// Return to authenticated state and drop every selection-related cache
	// (counts, recent, UID validity/next and the read-only mode). The next
	// SELECT re-reads EXISTS/RECENT/UID data from the database, so the
	// post-CLOSE view always reflects the real remaining messages.
	resetSelectionState(state)

	// Always complete successfully per RFC 3501
	deps.SendResponse(conn, fmt.Sprintf("%s OK CLOSE completed", tag))
}

// expungeDeletedMessagesTx removes every message_mailbox row carrying the
// \Deleted flag in the given mailbox within a single transaction. The bulk
// delete is atomic: either all marked rows are removed or none are.
func expungeDeletedMessagesTx(userDB *sql.DB, mailboxID int64) error {
	tx, err := userDB.Begin()
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`
		DELETE FROM message_mailbox
		WHERE mailbox_id = ? AND flags LIKE '%\Deleted%'
	`, mailboxID); err != nil {
		return fmt.Errorf("delete \\Deleted messages: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit expunge transaction: %w", err)
	}
	return nil
}

// resetSelectionState clears all per-selection session state, returning the
// connection to the authenticated (not-selected) state.
func resetSelectionState(state *models.ClientState) {
	state.SelectedFolder = ""
	state.SelectedMailboxID = 0
	state.SelectedReadOnly = false
	state.LastMessageCount = 0
	state.LastRecentCount = 0
	state.UIDValidity = 0
	state.UIDNext = 0
}

// ===== UNSELECT =====

func HandleUnselect(deps ServerDeps, conn net.Conn, tag string, parts []string, state *models.ClientState) {
	// RFC 3691: UNSELECT takes no arguments.
	if len(parts) > 2 {
		deps.SendResponse(conn, fmt.Sprintf("%s BAD UNSELECT takes no arguments", tag))
		return
	}

	if !state.Authenticated {
		deps.SendResponse(conn, fmt.Sprintf("%s NO Please authenticate first", tag))
		return
	}

	if state.SelectedMailboxID == 0 {
		deps.SendResponse(conn, fmt.Sprintf("%s NO No folder selected", tag))
		return
	}

	// Close mailbox without expunging messages; clear all selection caches
	// and the read-only access mode.
	resetSelectionState(state)
	deps.SendResponse(conn, fmt.Sprintf("%s OK UNSELECT completed", tag))
}
