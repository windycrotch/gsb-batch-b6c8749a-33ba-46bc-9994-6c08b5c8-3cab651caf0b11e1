package selection_test

import (
	"database/sql"
	"strings"
	"testing"

	"raven/internal/db"
	"raven/internal/models"
	"raven/internal/server"
)

// newSelectionTestEnv creates a lightweight test server on a temp SQLite
// DBManager (no TLS certs / external services) with one authenticated user.
func newSelectionTestEnv(t *testing.T, username string) (*server.TestInterface, *db.DBManager, *sql.DB, *models.ClientState) {
	t.Helper()

	dbMgr := server.CreateTestDB(t)
	t.Cleanup(func() { _ = dbMgr.Close() })

	srv := server.TestServerWithDBManager(dbMgr)
	server.CreateTestUser(t, dbMgr, username)
	state := server.SetupAuthenticatedState(t, srv, username)

	email := username + "@localhost"
	userDB, err := dbMgr.GetUserDB(email)
	if err != nil {
		t.Fatalf("GetUserDB(%s): %v", email, err)
	}
	return srv, dbMgr, userDB, state
}

func selMailboxID(t *testing.T, userDB *sql.DB, name string) int64 {
	t.Helper()
	id, err := db.GetMailboxByNamePerUser(userDB, name)
	if err != nil {
		t.Fatalf("GetMailboxByNamePerUser(%s): %v", name, err)
	}
	return id
}

// TestSelection_AccessModeTracking verifies that SELECT records read-write
// mode and EXAMINE records read-only mode on the shared ClientState, and
// that switching selection (including between the two verbs) updates it.
func TestSelection_AccessModeTracking(t *testing.T) {
	srv, dbMgr, userDB, state := newSelectionTestEnv(t, "selmode")
	inboxID := selMailboxID(t, userDB, "INBOX")
	sentID := selMailboxID(t, userDB, "Sent")

	server.InsertTestMail(t, dbMgr, "selmode", "In", "s@x.com", "selmode@localhost", "INBOX")
	server.InsertTestMail(t, dbMgr, "selmode", "Sent", "selmode@localhost", "r@x.com", "Sent")

	// Initially no selection: write helper considers it non-mutable.
	if state.CanMutateSelection() {
		t.Fatal("unselected state must not be mutable")
	}

	// EXAMINE INBOX -> read-only.
	conn := server.NewMockConn()
	srv.HandleExamine(conn, "M1", []string{"M1", "EXAMINE", "INBOX"}, state)
	resp := conn.GetWrittenData()
	if !strings.Contains(resp, "M1 OK [READ-ONLY] EXAMINE completed") {
		t.Fatalf("EXAMINE completion missing:\n%s", resp)
	}
	if !state.SelectedReadOnly {
		t.Error("EXAMINE must set SelectedReadOnly=true")
	}
	if state.SelectedMailboxID != inboxID {
		t.Errorf("SelectedMailboxID = %d, want INBOX %d", state.SelectedMailboxID, inboxID)
	}
	if state.CanMutateSelection() {
		t.Error("EXAMINE selection must not be mutable")
	}

	// SELECT INBOX on the same connection/state -> read-write.
	conn.ClearWriteBuffer()
	srv.HandleSelect(conn, "M2", []string{"M2", "SELECT", "INBOX"}, state)
	resp = conn.GetWrittenData()
	if !strings.Contains(resp, "M2 OK [READ-WRITE] SELECT completed") {
		t.Fatalf("SELECT completion missing:\n%s", resp)
	}
	if state.SelectedReadOnly {
		t.Error("SELECT must clear SelectedReadOnly")
	}
	if !state.CanMutateSelection() {
		t.Error("SELECT selection must be mutable")
	}

	// Switching to EXAMINE Sent carries the read-only mode with the new ID.
	conn.ClearWriteBuffer()
	srv.HandleExamine(conn, "M3", []string{"M3", "EXAMINE", "Sent"}, state)
	if !state.SelectedReadOnly {
		t.Error("EXAMINE Sent must set SelectedReadOnly=true")
	}
	if state.SelectedMailboxID != sentID {
		t.Errorf("SelectedMailboxID = %d, want Sent %d", state.SelectedMailboxID, sentID)
	}
	if state.SelectedFolder != "Sent" {
		t.Errorf("SelectedFolder = %q, want Sent", state.SelectedFolder)
	}

	// Switching back to SELECT INBOX restores read-write and the old ID.
	conn.ClearWriteBuffer()
	srv.HandleSelect(conn, "M4", []string{"M4", "SELECT", "INBOX"}, state)
	if state.SelectedReadOnly || state.SelectedMailboxID != inboxID {
		t.Errorf("back to SELECT INBOX: ro=%v id=%d want ro=false id=%d",
			state.SelectedReadOnly, state.SelectedMailboxID, inboxID)
	}
}

// TestClose_ReadWrite_StoreThenClose_ReselectCounts reproduces the issue's
// ordering on one session: SELECT (caches populated) -> STORE \Deleted on a
// batch -> CLOSE physically removes the marked messages and resets every
// selection cache -> re-SELECT reports the real remaining EXISTS/RECENT and
// fresh UID data. There must be no window where the rows are gone but the
// session still shows the old count.
func TestClose_ReadWrite_StoreThenClose_ReselectCounts(t *testing.T) {
	srv, dbMgr, userDB, state := newSelectionTestEnv(t, "selclose")
	inboxID := selMailboxID(t, userDB, "INBOX")

	var msgIDs []int64
	for i := 1; i <= 4; i++ {
		msgIDs = append(msgIDs, server.InsertTestMail(t, dbMgr, "selclose",
			"Msg", "s@x.com", "selclose@localhost", "INBOX"))
	}

	// SELECT through the handler so the session caches are initialized from DB.
	selConn := server.NewMockConn()
	srv.HandleSelect(selConn, "C0", []string{"C0", "SELECT", "INBOX"}, state)
	if !strings.Contains(selConn.GetWrittenData(), "* 4 EXISTS") {
		t.Fatalf("initial SELECT should report 4 EXISTS:\n%s", selConn.GetWrittenData())
	}
	if state.LastMessageCount != 4 || state.UIDNext != 5 {
		t.Fatalf("initial caches: count=%d uidnext=%d, want 4/5", state.LastMessageCount, state.UIDNext)
	}
	uidValidity := state.UIDValidity
	if uidValidity == 0 {
		t.Fatal("UIDValidity should be populated by SELECT")
	}

	// Same session: mark sequence 1 and 2 \Deleted in one atomic STORE batch.
	storeConn := server.NewMockConn()
	srv.HandleStore(storeConn, "C1", []string{"C1", "STORE", "1,2", "+FLAGS", `(\Deleted)`}, state)
	storeResp := storeConn.GetWrittenData()
	if !strings.Contains(storeResp, "C1 OK STORE completed") {
		t.Fatalf("STORE should succeed:\n%s", storeResp)
	}
	for _, msgID := range msgIDs[:2] {
		var flags string
		if err := userDB.QueryRow(`SELECT flags FROM message_mailbox WHERE message_id = ? AND mailbox_id = ?`, msgID, inboxID).Scan(&flags); err != nil {
			t.Fatalf("query flags for %d: %v", msgID, err)
		}
		if !strings.Contains(flags, `\Deleted`) {
			t.Errorf("message %d should be \\Deleted, flags=%q", msgID, flags)
		}
	}

	// CLOSE in read-write mode: atomic physical deletion of \Deleted rows.
	closeConn := server.NewMockConn()
	srv.HandleClose(closeConn, "C2", state)
	if !strings.Contains(closeConn.GetWrittenData(), "C2 OK CLOSE completed") {
		t.Fatalf("CLOSE should complete OK:\n%s", closeConn.GetWrittenData())
	}
	if strings.Contains(closeConn.GetWrittenData(), "EXPUNGE") {
		t.Errorf("CLOSE must not send EXPUNGE responses:\n%s", closeConn.GetWrittenData())
	}

	// Immediately after CLOSE the session is back in authenticated state and
	// all count/UID caches are reset (no stale old values survive).
	if state.SelectedMailboxID != 0 || state.SelectedFolder != "" || state.SelectedReadOnly {
		t.Errorf("CLOSE did not clear selection: id=%d folder=%q ro=%v",
			state.SelectedMailboxID, state.SelectedFolder, state.SelectedReadOnly)
	}
	if state.LastMessageCount != 0 || state.LastRecentCount != 0 || state.UIDValidity != 0 || state.UIDNext != 0 {
		t.Errorf("CLOSE did not reset caches: count=%d recent=%d uv=%d un=%d",
			state.LastMessageCount, state.LastRecentCount, state.UIDValidity, state.UIDNext)
	}
	var dbCount int
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, inboxID).Scan(&dbCount); err != nil {
		t.Fatalf("count after CLOSE: %v", err)
	}
	if dbCount != 2 {
		t.Fatalf("DB should hold 2 messages after CLOSE, got %d", dbCount)
	}
	// The two marked rows are physically gone; the other two remain.
	for _, msgID := range msgIDs[:2] {
		var n int
		if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE message_id = ?`, msgID).Scan(&n); err != nil {
			t.Fatalf("count rows for deleted msg %d: %v", msgID, err)
		}
		if n != 0 {
			t.Errorf("marked message %d should be removed by CLOSE, still has %d rows", msgID, n)
		}
	}
	for _, msgID := range msgIDs[2:] {
		var n int
		if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE message_id = ?`, msgID).Scan(&n); err != nil {
			t.Fatalf("count rows for retained msg %d: %v", msgID, err)
		}
		if n != 1 {
			t.Errorf("unmarked message %d should remain, rows=%d", msgID, n)
		}
	}

	// Re-SELECT the same mailbox on the same session: EXISTS/RECENT and UID
	// metadata must be re-read from the database and reflect the remainder.
	reConn := server.NewMockConn()
	srv.HandleSelect(reConn, "C3", []string{"C3", "SELECT", "INBOX"}, state)
	reResp := reConn.GetWrittenData()
	if !strings.Contains(reResp, "C3 OK [READ-WRITE] SELECT completed") {
		t.Fatalf("re-SELECT should succeed read-write:\n%s", reResp)
	}
	if !strings.Contains(reResp, "* 2 EXISTS") {
		t.Errorf("re-SELECT must report * 2 EXISTS (real remaining count), got:\n%s", reResp)
	}
	if !strings.Contains(reResp, "* 0 RECENT") {
		t.Errorf("re-SELECT must report * 0 RECENT for unflagged messages, got:\n%s", reResp)
	}
	if !strings.Contains(reResp, "UIDVALIDITY ") || !strings.Contains(reResp, "UIDNEXT 5") {
		t.Errorf("re-SELECT must refresh UID metadata (UIDNEXT 5), got:\n%s", reResp)
	}
	if state.LastMessageCount != 2 || state.LastRecentCount != 0 {
		t.Errorf("re-SELECT caches: count=%d recent=%d, want 2/0", state.LastMessageCount, state.LastRecentCount)
	}
	if state.UIDValidity != uidValidity {
		t.Errorf("UIDValidity changed across CLOSE/SELECT: %d -> %d", uidValidity, state.UIDValidity)
	}
	if state.UIDNext != 5 {
		t.Errorf("UIDNext = %d after re-SELECT, want 5 (UIDs are not reused)", state.UIDNext)
	}
}

// TestClose_ReadOnlyKeepsDeletedAndResetsMode is the selection-package view of
// the EXAMINE/CLOSE linkage: a \Deleted message present before EXAMINE survives
// CLOSE, the session returns to authenticated state with mode cleared, and a
// fresh SELECT still counts all messages.
func TestClose_ReadOnlyKeepsDeletedAndResetsMode(t *testing.T) {
	srv, dbMgr, userDB, state := newSelectionTestEnv(t, "selroclose")
	inboxID := selMailboxID(t, userDB, "INBOX")

	msg1 := server.InsertTestMail(t, dbMgr, "selroclose", "Keep", "s@x.com", "selroclose@localhost", "INBOX")
	msg2 := server.InsertTestMail(t, dbMgr, "selroclose", "Deleted", "s@x.com", "selroclose@localhost", "INBOX")
	if _, err := userDB.Exec(`UPDATE message_mailbox SET flags = '\Deleted' WHERE message_id = ? AND mailbox_id = ?`, msg2, inboxID); err != nil {
		t.Fatalf("seed deleted flag: %v", err)
	}

	exConn := server.NewMockConn()
	srv.HandleExamine(exConn, "D1", []string{"D1", "EXAMINE", "INBOX"}, state)
	if !state.SelectedReadOnly {
		t.Fatal("expected read-only selection")
	}

	closeConn := server.NewMockConn()
	srv.HandleClose(closeConn, "D2", state)
	if !strings.Contains(closeConn.GetWrittenData(), "D2 OK CLOSE completed") {
		t.Fatalf("read-only CLOSE should still OK:\n%s", closeConn.GetWrittenData())
	}
	if state.SelectedMailboxID != 0 || state.SelectedReadOnly {
		t.Error("CLOSE must return to authenticated state and clear read-only mode")
	}
	if n := countSelection(t, userDB, inboxID); n != 2 {
		t.Fatalf("read-only CLOSE must not delete; count=%d want 2", n)
	}
	var flags string
	if err := userDB.QueryRow(`SELECT flags FROM message_mailbox WHERE message_id = ?`, msg2).Scan(&flags); err != nil {
		t.Fatalf("deleted message row missing: %v", err)
	}
	if !strings.Contains(flags, `\Deleted`) {
		t.Errorf("\\Deleted flag must be preserved under EXAMINE CLOSE, got %q", flags)
	}
	_ = msg1

	reConn := server.NewMockConn()
	srv.HandleSelect(reConn, "D3", []string{"D3", "SELECT", "INBOX"}, state)
	if !strings.Contains(reConn.GetWrittenData(), "* 2 EXISTS") {
		t.Errorf("post-CLOSE SELECT must show 2 EXISTS:\n%s", reConn.GetWrittenData())
	}
}

func countSelection(t *testing.T, userDB *sql.DB, mailboxID int64) int {
	t.Helper()
	var n int
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, mailboxID).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}
