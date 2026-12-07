package server

import (
	"strings"
	"testing"

	"raven/internal/db"
)

// TestSessionScript_ReadOnlyExamineLifecycle drives the real command dispatch
// loop (handleClient) over an in-memory MockConn with one shared ClientState,
// scripting EXAMINE -> STORE (rejected) -> EXPUNGE (rejected) -> CLOSE (no
// deletion) -> SELECT. It proves the access mode flows through the actual
// connection loop and that post-CLOSE re-SELECT reports the true counts.
func TestSessionScript_ReadOnlyExamineLifecycle(t *testing.T) {
	dbMgr := CreateTestDB(t)
	t.Cleanup(func() { _ = dbMgr.Close() })
	srv := TestServerWithDBManager(dbMgr)
	CreateTestUser(t, dbMgr, "sessro")
	state := SetupAuthenticatedState(t, srv, "sessro")

	userDB, err := dbMgr.GetUserDB("sessro@localhost")
	if err != nil {
		t.Fatalf("GetUserDB: %v", err)
	}
	inboxID, err := db.GetMailboxByNamePerUser(userDB, "INBOX")
	if err != nil {
		t.Fatalf("INBOX id: %v", err)
	}

	var msg3ID int64
	for i := 1; i <= 3; i++ {
		id := InsertTestMail(t, dbMgr, "sessro", "Session Msg", "s@example.com", "sessro@localhost", "INBOX")
		if i == 3 {
			msg3ID = id
		}
	}
	// Mark the third message \Deleted before the EXAMINE session.
	if _, err := userDB.Exec(`UPDATE message_mailbox SET flags = '\Deleted' WHERE message_id = ? AND mailbox_id = ?`, msg3ID, inboxID); err != nil {
		t.Fatalf("seed deleted flag: %v", err)
	}

	conn := NewMockConn()
	script := strings.Join([]string{
		"R1 EXAMINE INBOX",
		"R2 STORE 1 +FLAGS (\\Seen)",
		"R3 EXPUNGE",
		"R4 CLOSE",
		"R5 SELECT INBOX",
	}, "\r\n") + "\r\n"
	conn.AddReadData(script)

	// Runs the whole script synchronously; the loop returns once the mocked
	// connection exhausts its read buffer.
	handleClient(srv.GetServer(), conn, state)

	resp := conn.GetWrittenData()
	lines := strings.Split(strings.TrimSpace(resp), "\r\n")

	assertLineContains(t, lines, "R1 OK [READ-ONLY] EXAMINE completed", "EXAMINE completion")
	assertLineContains(t, lines, "R2 NO [READ-ONLY]", "read-only STORE rejection")
	assertLineContains(t, lines, "R3 NO [READ-ONLY]", "read-only EXPUNGE rejection")
	assertLineContains(t, lines, "R4 OK CLOSE completed", "read-only CLOSE completion")
	assertLineContains(t, lines, "R5 OK [READ-WRITE] SELECT completed", "post-CLOSE SELECT completion")

	// No untagged EXPUNGE notifications may appear anywhere in the session.
	for _, line := range lines {
		if strings.HasPrefix(line, "* ") && strings.Contains(line, " EXPUNGE") {
			t.Errorf("unexpected untagged EXPUNGE line under EXAMINE:\n%s", line)
		}
	}

	// Both SELECTs (R1 and R5) must report 3 EXISTS because nothing was deleted.
	exists := extractExistsLines(lines)
	if len(exists) == 0 || exists[0] != "* 3 EXISTS" || exists[len(exists)-1] != "* 3 EXISTS" {
		t.Errorf("expected * 3 EXISTS for both SELECTs, got %v", exists)
	}

	// Database truth: all three rows remain, including the \Deleted one.
	var count int
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, inboxID).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 3 {
		t.Errorf("DB count after read-only session = %d, want 3", count)
	}
	var flags string
	if err := userDB.QueryRow(`SELECT flags FROM message_mailbox WHERE message_id = ?`, msg3ID).Scan(&flags); err != nil {
		t.Fatalf("deleted message row missing: %v", err)
	}
	if !strings.Contains(flags, `\Deleted`) {
		t.Errorf("pre-existing \\Deleted flag lost under EXAMINE/CLOSE: %q", flags)
	}

	// The session ends with R5 SELECT: selected, read-write, cache fresh.
	if state.SelectedMailboxID != inboxID || state.SelectedReadOnly {
		t.Errorf("final state: id=%d ro=%v want id=%d ro=false", state.SelectedMailboxID, state.SelectedReadOnly, inboxID)
	}
	if state.LastMessageCount != 3 {
		t.Errorf("final LastMessageCount = %d, want 3", state.LastMessageCount)
	}
}

// TestSessionScript_ReadWriteStoreCloseReselect counts the exact ordering from
// the issue on one in-memory connection: SELECT(4) -> STORE 1,2 \Deleted
// -> CLOSE (physical removal + cache reset) -> SELECT reports 2 EXISTS. The
// wire output and the shared state must never show the old count after the
// removal.
func TestSessionScript_ReadWriteStoreCloseReselect(t *testing.T) {
	dbMgr := CreateTestDB(t)
	t.Cleanup(func() { _ = dbMgr.Close() })
	srv := TestServerWithDBManager(dbMgr)
	CreateTestUser(t, dbMgr, "sessrw")
	state := SetupAuthenticatedState(t, srv, "sessrw")

	userDB, err := dbMgr.GetUserDB("sessrw@localhost")
	if err != nil {
		t.Fatalf("GetUserDB: %v", err)
	}
	inboxID, err := db.GetMailboxByNamePerUser(userDB, "INBOX")
	if err != nil {
		t.Fatalf("INBOX id: %v", err)
	}

	var msgIDs []int64
	for i := 1; i <= 4; i++ {
		msgIDs = append(msgIDs, InsertTestMail(t, dbMgr, "sessrw", "Session Msg", "s@example.com", "sessrw@localhost", "INBOX"))
	}

	conn := NewMockConn()
	script := strings.Join([]string{
		"W1 SELECT INBOX",
		"W2 STORE 1,2 +FLAGS (\\Deleted)",
		"W3 CLOSE",
		"W4 SELECT INBOX",
	}, "\r\n") + "\r\n"
	conn.AddReadData(script)

	handleClient(srv.GetServer(), conn, state)

	resp := conn.GetWrittenData()
	lines := strings.Split(strings.TrimSpace(resp), "\r\n")

	assertLineContains(t, lines, "W1 OK [READ-WRITE] SELECT completed", "initial SELECT")
	assertLineContains(t, lines, "W2 OK STORE completed", "batch STORE")
	assertLineContains(t, lines, "W3 OK CLOSE completed", "CLOSE")
	assertLineContains(t, lines, "W4 OK [READ-WRITE] SELECT completed", "re-SELECT")

	exists := extractExistsLines(lines)
	if len(exists) < 2 || exists[0] != "* 4 EXISTS" || exists[len(exists)-1] != "* 2 EXISTS" {
		t.Errorf("EXISTS progression = %v, want first * 4 EXISTS and last * 2 EXISTS", exists)
	}

	// STORE emitted FETCH for sequences 1 and 2 with \Deleted.
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "* 1 FETCH (FLAGS (\\Deleted))") ||
		!strings.Contains(joined, "* 2 FETCH (FLAGS (\\Deleted))") {
		t.Errorf("expected FETCH \\Deleted for seq 1 and 2, got:\n%s", joined)
	}
	// CLOSE never emits EXPUNGE lines.
	for _, line := range lines {
		if strings.HasPrefix(line, "* ") && strings.Contains(line, " EXPUNGE") {
			t.Errorf("CLOSE/STORE session must not contain untagged EXPUNGE: %s", line)
		}
	}

	// Database: first two (oldest UIDs) removed, last two remain.
	var count int
	if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE mailbox_id = ?`, inboxID).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Fatalf("DB count after CLOSE = %d, want 2", count)
	}
	for i, msgID := range msgIDs {
		var n int
		if err := userDB.QueryRow(`SELECT COUNT(*) FROM message_mailbox WHERE message_id = ?`, msgID).Scan(&n); err != nil {
			t.Fatalf("rows for msg %d: %v", msgID, err)
		}
		want := 1
		if i < 2 {
			want = 0
		}
		if n != want {
			t.Errorf("message index %d (id=%d) rows=%d, want %d", i, msgID, n, want)
		}
	}

	// Final session cache comes from the W4 SELECT against the post-CLOSE DB.
	if state.SelectedMailboxID != inboxID {
		t.Errorf("final SelectedMailboxID = %d, want %d", state.SelectedMailboxID, inboxID)
	}
	if state.SelectedReadOnly {
		t.Error("final selection must be read-write")
	}
	if state.LastMessageCount != 2 {
		t.Errorf("final LastMessageCount = %d, want 2 (no stale old count)", state.LastMessageCount)
	}
}

// TestSessionScript_UIDStoreRespectsReadOnly checks the UID write path through
// the dispatch loop also honors EXAMINE.
func TestSessionScript_UIDStoreRespectsReadOnly(t *testing.T) {
	dbMgr := CreateTestDB(t)
	t.Cleanup(func() { _ = dbMgr.Close() })
	srv := TestServerWithDBManager(dbMgr)
	CreateTestUser(t, dbMgr, "sessuidro")
	state := SetupAuthenticatedState(t, srv, "sessuidro")

	userDB, err := dbMgr.GetUserDB("sessuidro@localhost")
	if err != nil {
		t.Fatalf("GetUserDB: %v", err)
	}
	inboxID, _ := db.GetMailboxByNamePerUser(userDB, "INBOX")
	msgID := InsertTestMail(t, dbMgr, "sessuidro", "M", "s@x.com", "sessuidro@localhost", "INBOX")

	conn := NewMockConn()
	conn.AddReadData("U1 EXAMINE INBOX\r\nU2 UID STORE 1 +FLAGS (\\Seen)\r\n")
	handleClient(srv.GetServer(), conn, state)

	resp := conn.GetWrittenData()
	if !strings.Contains(resp, "U2 NO [READ-ONLY]") {
		t.Errorf("UID STORE under EXAMINE must be rejected, got:\n%s", resp)
	}
	var flags string
	if err := userDB.QueryRow(`SELECT flags FROM message_mailbox WHERE message_id = ?`, msgID).Scan(&flags); err != nil {
		t.Fatalf("query flags: %v", err)
	}
	if strings.Contains(flags, `\Seen`) {
		t.Errorf("UID STORE modified flags under EXAMINE: %q", flags)
	}
	_ = inboxID
}

func assertLineContains(t *testing.T, lines []string, want, description string) {
	t.Helper()
	for _, line := range lines {
		if strings.Contains(line, want) {
			return
		}
	}
	t.Errorf("%s: expected a line containing %q; full response:\n%s", description, want, strings.Join(lines, "\r\n"))
}

// extractExistsLines returns every "* N EXISTS" line in response order.
func extractExistsLines(lines []string) []string {
	var out []string
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] == "*" && fields[2] == "EXISTS" {
			out = append(out, line)
		}
	}
	return out
}
