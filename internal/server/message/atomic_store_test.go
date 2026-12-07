package message_test

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"raven/internal/db"
	"raven/internal/models"
	"raven/internal/server"
)

// newAtomicStoreEnv builds a TestInterface backed by a fresh temp SQLite
// DBManager, one registered user with the default mailboxes, the user's
// *sql.DB and an authenticated ClientState. No TLS certificates or external
// services are involved; the DB is closed through t.Cleanup before the
// temporary directory is removed (important on Windows).
func newAtomicStoreEnv(t *testing.T, username string) (srv *server.TestInterface, dbMgr *db.DBManager, userDB *sql.DB, state *models.ClientState) {
	t.Helper()

	dbMgr = server.CreateTestDB(t)
	t.Cleanup(func() { _ = dbMgr.Close() })

	srv = server.TestServerWithDBManager(dbMgr)
	server.CreateTestUser(t, dbMgr, username)
	state = server.SetupAuthenticatedState(t, srv, username)

	email := username
	if !strings.Contains(email, "@") {
		email = username + "@localhost"
	}
	var err error
	userDB, err = dbMgr.GetUserDB(email)
	if err != nil {
		t.Fatalf("GetUserDB(%s): %v", email, err)
	}
	return srv, dbMgr, userDB, state
}

func atomicMailboxID(t *testing.T, userDB *sql.DB, name string) int64 {
	t.Helper()
	id, err := db.GetMailboxByNamePerUser(userDB, name)
	if err != nil {
		t.Fatalf("GetMailboxByNamePerUser(%s): %v", name, err)
	}
	return id
}

// mailboxRow describes the current message_mailbox row(s) for a message.
type mailboxRow struct {
	MailboxID         int64
	Flags             string
	PreviousMailboxID sql.NullInt64
	RowCount          int
}

func loadMailboxRow(t *testing.T, userDB *sql.DB, messageID int64) mailboxRow {
	t.Helper()
	var row mailboxRow
	err := userDB.QueryRow(`
		SELECT mailbox_id, COALESCE(flags, ''), previous_mailbox_id
		FROM message_mailbox WHERE message_id = ?
	`, messageID).Scan(&row.MailboxID, &row.Flags, &row.PreviousMailboxID)
	if err == sql.ErrNoRows {
		t.Fatalf("message %d has no message_mailbox row", messageID)
	}
	if err != nil {
		t.Fatalf("load message %d: %v", messageID, err)
	}
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE message_id = ?`, messageID).Scan(&row.RowCount); err != nil {
		t.Fatalf("count rows for message %d: %v", messageID, err)
	}
	return row
}

func countInMailbox(t *testing.T, userDB *sql.DB, mailboxID int64) int {
	t.Helper()
	var n int
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, mailboxID).Scan(&n); err != nil {
		t.Fatalf("count mailbox %d: %v", mailboxID, err)
	}
	return n
}

func responseLines(response string) []string {
	return strings.Split(strings.TrimSpace(response), "\r\n")
}

func hasUntaggedExpungeLine(response string) bool {
	for _, line := range responseLines(response) {
		if strings.HasPrefix(line, "* ") && strings.Contains(line, "EXPUNGE") {
			return true
		}
	}
	return false
}

// TestAtomicStore_MainPathBatchFlags covers the happy path of a multi-message
// STORE: every message in the batch gets the new flags, each produces a FETCH
// notification and the tagged completion is OK.
func TestAtomicStore_MainPathBatchFlags(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atommain")
	inboxID := atomicMailboxID(t, userDB, "INBOX")

	var msgIDs []int64
	for i := 1; i <= 3; i++ {
		msgIDs = append(msgIDs, server.InsertTestMail(t, dbMgr, "atommain",
			"Subject", "sender@example.com", "atommain@localhost", "INBOX"))
	}
	state.SelectedMailboxID = inboxID

	conn := server.NewMockConn()
	srv.HandleStore(conn, "T1", []string{"T1", "STORE", "1:3", "+FLAGS", `(\Seen`, `\Flagged)`}, state)

	resp := conn.GetWrittenData()
	if !strings.Contains(resp, "T1 OK STORE completed") {
		t.Fatalf("expected tagged OK, got:\n%s", resp)
	}
	for _, seq := range []int{1, 2, 3} {
		needle := "* " + strconv.Itoa(seq) + " FETCH"
		if !strings.Contains(resp, needle) {
			t.Errorf("expected %q in response:\n%s", needle, resp)
		}
	}
	if strings.Count(resp, "FETCH (FLAGS") != 3 {
		t.Errorf("expected exactly 3 FETCH flag responses, got:\n%s", resp)
	}

	for i, msgID := range msgIDs {
		row := loadMailboxRow(t, userDB, msgID)
		if row.MailboxID != inboxID {
			t.Errorf("message %d (%d) should stay in INBOX %d, found in %d", i+1, msgID, inboxID, row.MailboxID)
		}
		if !strings.Contains(row.Flags, `\Seen`) || !strings.Contains(row.Flags, `\Flagged`) {
			t.Errorf("message %d flags = %q, want \\Seen and \\Flagged", msgID, row.Flags)
		}
	}
	if state.LastMessageCount != 3 {
		t.Errorf("state.LastMessageCount = %d, want 3", state.LastMessageCount)
	}
}

// TestAtomicStore_ReadOnlyRejection verifies the selection access mode drives
// write authorization: EXAMINE rejects STORE and EXPUNGE with [READ-ONLY] NO
// and leaves the database untouched; CLOSE under EXAMINE removes nothing
// but still returns to the authenticated state; a following SELECT reports
// the true counts.
func TestAtomicStore_ReadOnlyRejection(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomro")
	inboxID := atomicMailboxID(t, userDB, "INBOX")

	msg1 := server.InsertTestMail(t, dbMgr, "atomro", "One", "s@x.com", "atomro@localhost", "INBOX")
	msg2 := server.InsertTestMail(t, dbMgr, "atomro", "Two", "s@x.com", "atomro@localhost", "INBOX")

	// msg1 starts with \Seen; msg2 is pre-marked \Deleted (as if a previous
	// RW session had marked it). Neither must change under EXAMINE.
	if _, err := userDB.Exec(`UPDATE message_mailbox SET flags = '\Seen' WHERE message_id = ? AND mailbox_id = ?`, msg1, inboxID); err != nil {
		t.Fatalf("seed msg1 flags: %v", err)
	}
	if _, err := userDB.Exec(`UPDATE message_mailbox SET flags = '\Deleted' WHERE message_id = ? AND mailbox_id = ?`, msg2, inboxID); err != nil {
		t.Fatalf("seed msg2 deleted flag: %v", err)
	}

	// Open with EXAMINE through the real handler so the mode is recorded.
	exConn := server.NewMockConn()
	srv.HandleExamine(exConn, "E1", []string{"E1", "EXAMINE", "INBOX"}, state)
	if !strings.Contains(exConn.GetWrittenData(), "E1 OK [READ-ONLY] EXAMINE completed") {
		t.Fatalf("EXAMINE did not complete read-only:\n%s", exConn.GetWrittenData())
	}
	if !state.SelectedReadOnly {
		t.Fatal("expected state.SelectedReadOnly=true after EXAMINE")
	}

	// STORE must be rejected and must not modify flags.
	storeConn := server.NewMockConn()
	srv.HandleStore(storeConn, "S1", []string{"S1", "STORE", "1", "+FLAGS", `(\Deleted)`}, state)
	storeResp := storeConn.GetWrittenData()
	if !strings.Contains(storeResp, "S1 NO [READ-ONLY]") {
		t.Errorf("expected S1 NO [READ-ONLY], got:\n%s", storeResp)
	}
	if strings.Contains(storeResp, "S1 OK") || strings.Contains(storeResp, "* 1 FETCH") {
		t.Errorf("read-only STORE must not succeed or emit FETCH, got:\n%s", storeResp)
	}
	if row := loadMailboxRow(t, userDB, msg1); !strings.Contains(row.Flags, `\Seen`) || strings.Contains(row.Flags, `\Deleted`) {
		t.Errorf("msg1 flags changed under EXAMINE: %q", row.Flags)
	}

	// EXPUNGE must be rejected and must not remove the \Deleted message.
	expConn := server.NewMockConn()
	srv.HandleExpunge(expConn, "X1", []string{"X1", "EXPUNGE"}, state)
	expResp := expConn.GetWrittenData()
	if !strings.Contains(expResp, "X1 NO [READ-ONLY]") {
		t.Errorf("expected X1 NO [READ-ONLY], got:\n%s", expResp)
	}
	if hasUntaggedExpungeLine(expResp) {
		t.Errorf("read-only EXPUNGE must not emit EXPUNGE notifications:\n%s", expResp)
	}
	if countInMailbox(t, userDB, inboxID) != 2 {
		t.Error("read-only EXPUNGE removed messages")
	}

	// CLOSE under EXAMINE: OK, no deletion, back to authenticated state.
	closeConn := server.NewMockConn()
	srv.HandleClose(closeConn, "C1", state)
	closeResp := closeConn.GetWrittenData()
	if !strings.Contains(closeResp, "C1 OK CLOSE completed") {
		t.Errorf("expected C1 OK CLOSE completed, got:\n%s", closeResp)
	}
	if hasUntaggedExpungeLine(closeResp) {
		t.Errorf("CLOSE under EXAMINE must not emit EXPUNGE lines:\n%s", closeResp)
	}
	if countInMailbox(t, userDB, inboxID) != 2 {
		t.Errorf("CLOSE under EXAMINE removed messages; count=%d", countInMailbox(t, userDB, inboxID))
	}
	if row := loadMailboxRow(t, userDB, msg2); row.MailboxID != inboxID || !strings.Contains(row.Flags, `\Deleted`) {
		t.Errorf("the \\Deleted message must survive read-only CLOSE: %+v", row)
	}
	if state.SelectedMailboxID != 0 || state.SelectedReadOnly {
		t.Errorf("CLOSE must clear selection and read-only mode: id=%d ro=%v", state.SelectedMailboxID, state.SelectedReadOnly)
	}
	if !state.Authenticated {
		t.Error("CLOSE must keep the session authenticated")
	}
	if state.LastMessageCount != 0 || state.LastRecentCount != 0 || state.UIDValidity != 0 || state.UIDNext != 0 {
		t.Errorf("CLOSE must reset selection caches: %+v", state)
	}

	// Re-SELECT: EXISTS must reflect the real remaining count (2).
	reConn := server.NewMockConn()
	srv.HandleSelect(reConn, "R1", []string{"R1", "SELECT", "INBOX"}, state)
	reResp := reConn.GetWrittenData()
	if !strings.Contains(reResp, "R1 OK [READ-WRITE] SELECT completed") {
		t.Errorf("re-SELECT should be read-write, got:\n%s", reResp)
	}
	if !strings.Contains(reResp, "* 2 EXISTS") {
		t.Errorf("re-SELECT must report * 2 EXISTS, got:\n%s", reResp)
	}
	if state.SelectedReadOnly {
		t.Error("SELECT must clear the read-only mode")
	}
	if state.LastMessageCount != 2 {
		t.Errorf("state.LastMessageCount after re-SELECT = %d, want 2", state.LastMessageCount)
	}
}

// TestAtomicStore_BatchRollback_OutOfRange ensures a batch containing an
// out-of-range sequence fails with an explicit NO and leaves every flag
// untouched (all-or-nothing validation before any write).
func TestAtomicStore_BatchRollback_OutOfRange(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomoor")
	inboxID := atomicMailboxID(t, userDB, "INBOX")

	msgIDs := make([]int64, 3)
	for i := range msgIDs {
		msgIDs[i] = server.InsertTestMail(t, dbMgr, "atomoor", "M", "s@x.com", "atomoor@localhost", "INBOX")
	}
	state.SelectedMailboxID = inboxID

	for _, set := range []string{"1,2,9", "1:9", "4"} {
		t.Run("set_"+set, func(t *testing.T) {
			conn := server.NewMockConn()
			srv.HandleStore(conn, "O1", []string{"O1", "STORE", set, "+FLAGS", `(\Flagged)`}, state)
			resp := conn.GetWrittenData()

			if !strings.Contains(resp, "O1 NO") {
				t.Fatalf("expected tagged NO for out-of-range set %q, got:\n%s", set, resp)
			}
			if !strings.Contains(strings.ToLower(resp), "out of range") {
				t.Errorf("NO should state the out-of-range reason, got:\n%s", resp)
			}
			if strings.Contains(resp, "* ") {
				t.Errorf("failed batch must not emit untagged responses, got:\n%s", resp)
			}
			for _, msgID := range msgIDs {
				row := loadMailboxRow(t, userDB, msgID)
				if strings.Contains(row.Flags, `\Flagged`) {
					t.Errorf("message %d kept a partially applied flag after rollback: %q", msgID, row.Flags)
				}
			}
		})
	}
}

// TestAtomicStore_BatchRollback_DatabaseFailure injects a SQLite failure on
// the second message of a three-message batch. The first update has already
// succeeded inside the transaction, but the rollback must undo it: the client
// receives a NO with the injected reason and no message keeps the new flag.
func TestAtomicStore_BatchRollback_DatabaseFailure(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomfail")
	inboxID := atomicMailboxID(t, userDB, "INBOX")

	msgIDs := make([]int64, 3)
	for i := range msgIDs {
		msgIDs[i] = server.InsertTestMail(t, dbMgr, "atomfail", "M", "s@x.com", "atomfail@localhost", "INBOX")
	}
	state.SelectedMailboxID = inboxID

	// Fail the UPDATE for exactly the second message (sequence 2 in UID order).
	// SQLite trigger bodies cannot bind parameters, so inline the numeric ID.
	trigger := fmt.Sprintf(`
		CREATE TRIGGER fail_atomic_update_msg2
		BEFORE UPDATE ON message_mailbox
		WHEN NEW.message_id = %d
		BEGIN
			SELECT RAISE(ABORT, 'injected mid-batch update failure');
		END;
	`, msgIDs[1])
	if _, err := userDB.Exec(trigger); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	conn := server.NewMockConn()
	srv.HandleStore(conn, "F1", []string{"F1", "STORE", "1:3", "+FLAGS", `(\Seen)`}, state)
	resp := conn.GetWrittenData()

	if !strings.Contains(resp, "F1 NO STORE failed:") {
		t.Fatalf("expected tagged NO with failure reason, got:\n%s", resp)
	}
	if !strings.Contains(resp, "injected mid-batch update failure") {
		t.Errorf("NO should carry the underlying database reason, got:\n%s", resp)
	}
	if strings.Contains(resp, "* ") {
		t.Errorf("failed batch must not emit FETCH notifications, got:\n%s", resp)
	}

	// Every message must retain its original (empty) flags — including msg1
	// whose UPDATE succeeded before the injected failure.
	for i, msgID := range msgIDs {
		row := loadMailboxRow(t, userDB, msgID)
		if row.Flags != "" {
			t.Errorf("message %d (id=%d) flags = %q after rollback, want empty", i+1, msgID, row.Flags)
		}
		if row.MailboxID != inboxID {
			t.Errorf("message %d moved unexpectedly to %d", i+1, row.MailboxID)
		}
	}
}

// TestAtomicStore_JunkMoveBatchAtomicSuccess covers a mixed batch where one
// message already carries Junk (plain flag update) and another newly gains
// Junk (cross-mailbox move to Spam). The update and the move are one atomic
// result and the protocol notifications use adjusted sequence numbers.
func TestAtomicStore_JunkMoveBatchAtomicSuccess(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomjunk")
	inboxID := atomicMailboxID(t, userDB, "INBOX")
	spamID := atomicMailboxID(t, userDB, "Spam")

	msg1 := server.InsertTestMail(t, dbMgr, "atomjunk", "Keep", "s@x.com", "atomjunk@localhost", "INBOX")
	msg2 := server.InsertTestMail(t, dbMgr, "atomjunk", "SpamMe", "s@x.com", "atomjunk@localhost", "INBOX")

	// msg1 already has Junk, so adding Junk again is a plain in-place update.
	if _, err := userDB.Exec(`UPDATE message_mailbox SET flags = 'Junk' WHERE message_id = ? AND mailbox_id = ?`, msg1, inboxID); err != nil {
		t.Fatalf("seed Junk on msg1: %v", err)
	}
	state.SelectedMailboxID = inboxID

	conn := server.NewMockConn()
	srv.HandleStore(conn, "J1", []string{"J1", "STORE", "1,2", "+FLAGS", `(\Seen`, `Junk)`}, state)
	resp := conn.GetWrittenData()

	if !strings.Contains(resp, "J1 OK STORE completed") {
		t.Fatalf("expected OK for atomic mixed batch, got:\n%s", resp)
	}
	// msg1 stays in place and gets the FETCH notification at sequence 1.
	if !strings.Contains(resp, "* 1 FETCH") || !strings.Contains(resp, `\Seen`) {
		t.Errorf("expected FETCH for retained message 1, got:\n%s", resp)
	}
	// msg2 moves away and is reported as EXPUNGE at its adjusted sequence.
	if !strings.Contains(resp, "* 2 EXPUNGE") {
		t.Errorf("expected * 2 EXPUNGE for moved message 2, got:\n%s", resp)
	}
	if strings.Contains(resp, "* 2 FETCH") {
		t.Errorf("moved message must not receive a FETCH from the source mailbox, got:\n%s", resp)
	}

	row1 := loadMailboxRow(t, userDB, msg1)
	if row1.MailboxID != inboxID {
		t.Errorf("msg1 should remain in INBOX, found in %d", row1.MailboxID)
	}
	if !strings.Contains(row1.Flags, "Junk") || !strings.Contains(row1.Flags, `\Seen`) {
		t.Errorf("msg1 flags = %q, want Junk and \\Seen", row1.Flags)
	}

	row2 := loadMailboxRow(t, userDB, msg2)
	if row2.RowCount != 1 {
		t.Errorf("msg2 should have exactly one mailbox row after move, got %d", row2.RowCount)
	}
	if row2.MailboxID != spamID {
		t.Errorf("msg2 should be in Spam (%d), found in %d", spamID, row2.MailboxID)
	}
	if !strings.Contains(row2.Flags, "Junk") || !strings.Contains(row2.Flags, `\Seen`) {
		t.Errorf("moved msg2 flags = %q, want Junk and \\Seen", row2.Flags)
	}
	if !row2.PreviousMailboxID.Valid || row2.PreviousMailboxID.Int64 != inboxID {
		t.Errorf("msg2 previous_mailbox_id = %+v, want INBOX %d", row2.PreviousMailboxID, inboxID)
	}
	if countInMailbox(t, userDB, inboxID) != 1 || countInMailbox(t, userDB, spamID) != 1 {
		t.Errorf("counts after mixed batch: inbox=%d spam=%d, want 1/1",
			countInMailbox(t, userDB, inboxID), countInMailbox(t, userDB, spamID))
	}
	if state.LastMessageCount != 1 {
		t.Errorf("state.LastMessageCount = %d, want 1 after the move", state.LastMessageCount)
	}
}

// TestAtomicStore_JunkMoveSilent suppresses all untagged notifications for a
// .SILENT batch even when the Junk flag triggers a cross-mailbox move; the
// move itself still commits atomically.
func TestAtomicStore_JunkMoveSilent(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomjunksilent")
	inboxID := atomicMailboxID(t, userDB, "INBOX")
	spamID := atomicMailboxID(t, userDB, "Spam")

	msgID := server.InsertTestMail(t, dbMgr, "atomjunksilent", "M", "s@x.com", "atomjunksilent@localhost", "INBOX")
	state.SelectedMailboxID = inboxID

	conn := server.NewMockConn()
	srv.HandleStore(conn, "JS1", []string{"JS1", "STORE", "1", "FLAGS.SILENT", `(Junk)`}, state)
	resp := conn.GetWrittenData()

	if !strings.Contains(resp, "JS1 OK STORE completed") {
		t.Fatalf("silent Junk STORE should complete OK:\n%s", resp)
	}
	if strings.Contains(resp, "* ") {
		t.Errorf(".SILENT must suppress all untagged responses, got:\n%s", resp)
	}
	row := loadMailboxRow(t, userDB, msgID)
	if row.MailboxID != spamID {
		t.Errorf("silent Junk move should still move the message to Spam, found in %d", row.MailboxID)
	}
	if !strings.Contains(row.Flags, "Junk") {
		t.Errorf("moved message flags = %q, want Junk", row.Flags)
	}
}

// TestAtomicStore_JunkMoveBatchRollbackOnFailure injects a failure while the
// second message's cross-mailbox move is being inserted. The first move has
// already been applied inside the transaction; the rollback must restore it
// to INBOX with its original flags and leave Spam empty — move and flag
// changes are one atomic result.
func TestAtomicStore_JunkMoveBatchRollbackOnFailure(t *testing.T) {
	srv, dbMgr, userDB, state := newAtomicStoreEnv(t, "atomjfail")
	inboxID := atomicMailboxID(t, userDB, "INBOX")
	spamID := atomicMailboxID(t, userDB, "Spam")

	msg1 := server.InsertTestMail(t, dbMgr, "atomjfail", "One", "s@x.com", "atomjfail@localhost", "INBOX")
	msg2 := server.InsertTestMail(t, dbMgr, "atomjfail", "Two", "s@x.com", "atomjfail@localhost", "INBOX")
	state.SelectedMailboxID = inboxID

	// Fail the Spam insert for msg2 only. Trigger bodies cannot bind
	// parameters, so inline the numeric message/mailbox IDs.
	trigger := fmt.Sprintf(`
		CREATE TRIGGER fail_junk_move_msg2
		BEFORE INSERT ON message_mailbox
		WHEN NEW.message_id = %d AND NEW.mailbox_id = %d
		BEGIN
			SELECT RAISE(ABORT, 'injected junk move failure');
		END;
	`, msg2, spamID)
	if _, err := userDB.Exec(trigger); err != nil {
		t.Fatalf("create move failure trigger: %v", err)
	}

	conn := server.NewMockConn()
	srv.HandleStore(conn, "JF1", []string{"JF1", "STORE", "1,2", "+FLAGS", `(\Seen`, `Junk)`}, state)
	resp := conn.GetWrittenData()

	if !strings.Contains(resp, "JF1 NO STORE failed:") {
		t.Fatalf("expected tagged NO, got:\n%s", resp)
	}
	if !strings.Contains(resp, "injected junk move failure") {
		t.Errorf("NO should carry the move failure reason, got:\n%s", resp)
	}
	if strings.Contains(resp, "* ") {
		t.Errorf("failed atomic batch must not emit notifications, got:\n%s", resp)
	}

	for i, msgID := range []int64{msg1, msg2} {
		row := loadMailboxRow(t, userDB, msgID)
		if row.RowCount != 1 || row.MailboxID != inboxID {
			t.Errorf("msg%d must be restored to INBOX by rollback: %+v", i+1, row)
		}
		if row.Flags != "" {
			t.Errorf("msg%d flags = %q after rollback, want empty", i+1, row.Flags)
		}
	}
	if n := countInMailbox(t, userDB, spamID); n != 0 {
		t.Errorf("Spam must be empty after rolled-back move batch, got %d rows", n)
	}
	if n := countInMailbox(t, userDB, inboxID); n != 2 {
		t.Errorf("INBOX must still hold both messages after rollback, got %d", n)
	}
}
