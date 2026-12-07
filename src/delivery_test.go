package src

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestConfig(apiURL string) *Config {
	cfg := &Config{
		Name:                 "test",
		TGToken:              "test-token",
		TelegramAPIURL:       apiURL,
		ChatRoutes:           []ChatRoute{{MaxChatID: 100, TelegramChatID: -1001}},
		MaxRetries:           3,
		BaseRetryDelay:       time.Millisecond,
		TruncateLongMessages: false,
		TelegramFileLimitMB:  50,
		TelegramPhotoLimitMB: 10,
		Timezone:             "UTC",
	}
	formatter, err := NewFormatter(nil, time.UTC)
	if err != nil {
		panic(err)
	}
	cfg.Formatter = formatter
	return cfg
}

func newTestDB(t *testing.T, path string) *Database {
	t.Helper()
	db, err := NewDatabase(path)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}
	return db
}

func newTestBridge(t *testing.T, cfg *Config, db *Database) *Bridge {
	t.Helper()
	accountID, err := db.Account("test")
	if err != nil {
		t.Fatalf("failed to create test account: %v", err)
	}
	bridge := NewBridge(cfg, db, accountID)
	bridge.sender.sleepFunc = func(time.Duration) {}
	return bridge
}

func testMessage(id int, text string) Message {
	return Message{ID: id, ChatID: 100, SenderID: 7, Text: text, Status: MessageStatusNORMAL}
}

func storedMessage(t *testing.T, db *Database, accountID, maxMessageID int64) *StoredMessage {
	t.Helper()
	stored, err := db.MessageByMaxID(accountID, maxMessageID)
	if err != nil {
		t.Fatalf("failed to load message %d: %v", maxMessageID, err)
	}
	return stored
}

func TestSplitHTMLMessage(t *testing.T) {
	short := "hello <b>world</b>"
	if parts := SplitHTMLMessage(short, TelegramMessageLimit); len(parts) != 1 || parts[0] != short {
		t.Fatalf("short text must stay a single part, got %v", parts)
	}

	plain := strings.Repeat("a", 9000)
	parts := SplitHTMLMessage(plain, TelegramMessageLimit)
	if len(parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(parts))
	}
	joined := ""
	for _, part := range parts {
		if visible := CountVisibleCharacters(part); visible > TelegramMessageLimit {
			t.Fatalf("part exceeds the limit: %d visible characters", visible)
		}
		joined += part
	}
	if joined != plain {
		t.Fatalf("parts do not reassemble into the original text")
	}

	tagged := "<b>" + strings.Repeat("x", 5000) + "</b>"
	parts = SplitHTMLMessage(tagged, TelegramMessageLimit)
	if len(parts) != 2 {
		t.Fatalf("expected 2 parts, got %d", len(parts))
	}
	if !strings.HasSuffix(parts[0], "</b>") {
		t.Fatalf("first part must close the open tag: %q...", parts[0][len(parts[0])-10:])
	}
	if !strings.HasPrefix(parts[1], "<b>") || !strings.HasSuffix(parts[1], "</b>") {
		t.Fatalf("second part must reopen and close the tag: %q...%q", parts[1][:10], parts[1][len(parts[1])-10:])
	}
	visible := 0
	for _, part := range parts {
		visible += CountVisibleCharacters(part)
	}
	if visible != 5000 {
		t.Fatalf("visible characters changed after split: %d != 5000", visible)
	}
}

func TestSendRetryAfterLostResponseDoesNotDuplicate(t *testing.T) {
	mock := newMockTelegram(t)
	mock.dropNext = 1 // the first request is processed but its response is lost

	cfg := newTestConfig(mock.URL())
	sender := NewTelegramSender(cfg.TGToken, cfg.ChatRoutes, cfg)
	sender.sleepFunc = func(time.Duration) {}

	ids, err := sender.SendText("hello", 100, nil, "key-1")
	if err != nil {
		t.Fatalf("send failed: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("expected 1 message ID, got %v", ids)
	}
	if count := mock.messageCount(); count != 1 {
		t.Fatalf("retry after a lost response created a duplicate: %d messages in chat", count)
	}
}

func TestSendRetryAfterRateLimitDoesNotDuplicate(t *testing.T) {
	mock := newMockTelegram(t)
	mock.rateLimitNext = 1 // the first request is processed but answered with 429

	cfg := newTestConfig(mock.URL())
	sender := NewTelegramSender(cfg.TGToken, cfg.ChatRoutes, cfg)
	sender.sleepFunc = func(time.Duration) {}

	ids, err := sender.SendText("hello", 100, nil, "key-1")
	if err != nil {
		t.Fatalf("send failed: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("expected 1 message ID, got %v", ids)
	}
	if count := mock.messageCount(); count != 1 {
		t.Fatalf("retry after 429 created a duplicate: %d messages in chat", count)
	}
}

func TestRetriesExhaustedMarksMessageForRecovery(t *testing.T) {
	mock := newMockTelegram(t)
	mock.setFailAll(true)

	db := newTestDB(t, filepath.Join(t.TempDir(), "test.db"))
	defer db.Close()
	cfg := newTestConfig(mock.URL())
	bridge := newTestBridge(t, cfg, db)

	bridge.processMessage(testMessage(1, "hello"))

	stored := storedMessage(t, db, bridge.accountID, 1)
	if stored == nil {
		t.Fatal("message was silently dropped: no delivery record in the database")
	}
	if stored.Status != MessageStateRecovery {
		t.Fatalf("expected status %q after exhausted retries, got %q", MessageStateRecovery, stored.Status)
	}
	if count := mock.messageCount(); count != 0 {
		t.Fatalf("no message should have reached Telegram, got %d", count)
	}

	// Telegram recovers: the pending message is delivered without duplicates.
	mock.setFailAll(false)
	bridge.RecoverPendingMessages()

	stored = storedMessage(t, db, bridge.accountID, 1)
	if stored == nil || stored.Status != MessageStateConfirmed {
		t.Fatalf("expected confirmed delivery after recovery, got %+v", stored)
	}
	if len(stored.TelegramMessageIDs) != 1 {
		t.Fatalf("expected 1 Telegram message ID, got %v", stored.TelegramMessageIDs)
	}
	messages := mock.chatMessages(-1001)
	if len(messages) != 1 {
		t.Fatalf("expected exactly 1 message in Telegram, got %d", len(messages))
	}
	if !strings.Contains(messages[0].Text, "hello") {
		t.Fatalf("unexpected message text: %q", messages[0].Text)
	}
}

func TestLongMessageSplitEditAndDeleteCoverAllSegments(t *testing.T) {
	mock := newMockTelegram(t)
	db := newTestDB(t, filepath.Join(t.TempDir(), "test.db"))
	defer db.Close()
	cfg := newTestConfig(mock.URL()) // TruncateLongMessages = false → split
	bridge := newTestBridge(t, cfg, db)

	bridge.processMessage(testMessage(1, strings.Repeat("a", 9000)))

	stored := storedMessage(t, db, bridge.accountID, 1)
	if stored == nil || stored.Status != MessageStateConfirmed {
		t.Fatalf("expected confirmed delivery, got %+v", stored)
	}
	if len(stored.TelegramMessageIDs) != 3 {
		t.Fatalf("expected 3 recorded segments, got %v", stored.TelegramMessageIDs)
	}
	if count := mock.messageCount(); count != 3 {
		t.Fatalf("expected 3 messages in Telegram, got %d", count)
	}

	// Edit to a short text: the first segment is edited, the rest deleted.
	now := time.Now().Unix()
	bridge.handleEditedMessage(Message{
		ID: 1, ChatID: 100, SenderID: 7,
		Text: "short", Status: MessageStatusEDITED, UpdateTime: &now,
	})

	stored = storedMessage(t, db, bridge.accountID, 1)
	if stored == nil {
		t.Fatal("delivery record lost after edit")
	}
	if len(stored.TelegramMessageIDs) != 1 {
		t.Fatalf("expected 1 segment after shrinking edit, got %v", stored.TelegramMessageIDs)
	}
	edits := mock.allEdits()
	if len(edits) != 1 {
		t.Fatalf("expected 1 edit call, got %d", len(edits))
	}
	deletes := mock.allDeletes()
	if len(deletes) != 2 {
		t.Fatalf("expected 2 delete calls for the extra segments, got %d", len(deletes))
	}

	// Edit back to a long text: missing segments are sent.
	bridge.handleEditedMessage(Message{
		ID: 1, ChatID: 100, SenderID: 7,
		Text: strings.Repeat("b", 9000), Status: MessageStatusEDITED, UpdateTime: &now,
	})
	stored = storedMessage(t, db, bridge.accountID, 1)
	if len(stored.TelegramMessageIDs) != 3 {
		t.Fatalf("expected 3 segments after growing edit, got %v", stored.TelegramMessageIDs)
	}
	if count := mock.messageCount(); count != 3+2 {
		t.Fatalf("expected 2 new segment messages, got %d total", count)
	}

	// Delete: every segment is deleted and the record is removed.
	bridge.handleDeletedMessage(Message{ID: 1, ChatID: 100, SenderID: 7, Status: MessageStatusREMOVED})
	if deletes := mock.allDeletes(); len(deletes) != 2+3 {
		t.Fatalf("expected all 3 segments to be deleted, got %d delete calls", len(deletes))
	}
	if stored := storedMessage(t, db, bridge.accountID, 1); stored != nil {
		t.Fatalf("delivery record must be removed after delete, got %+v", stored)
	}
}

func TestRestartRecoversDeliveryAfterConfirmFailure(t *testing.T) {
	mock := newMockTelegram(t)
	dbPath := filepath.Join(t.TempDir(), "test.db")
	cfg := newTestConfig(mock.URL())

	// First "process": the message reaches Telegram, but the local database
	// fails right after the send, before the delivery is confirmed.
	db1 := newTestDB(t, dbPath)
	bridge1 := newTestBridge(t, cfg, db1)
	var once sync.Once
	mock.setOnStored(func() {
		once.Do(func() { db1.Close() })
	})

	bridge1.processMessage(testMessage(1, "hello"))

	if count := mock.messageCount(); count != 1 {
		t.Fatalf("expected 1 message in Telegram, got %d", count)
	}
	mock.setOnStored(nil)

	// Restart: a new bridge over the same database reconciles the pending
	// record without forwarding the message again.
	db2 := newTestDB(t, dbPath)
	defer db2.Close()
	bridge2 := newTestBridge(t, cfg, db2)

	stored := storedMessage(t, db2, bridge2.accountID, 1)
	if stored == nil || stored.Status != MessageStatePending {
		t.Fatalf("expected a pending record after the crash, got %+v", stored)
	}

	bridge2.RecoverPendingMessages()

	if count := mock.messageCount(); count != 1 {
		t.Fatalf("recovery forwarded the message again: %d messages in chat", count)
	}
	stored = storedMessage(t, db2, bridge2.accountID, 1)
	if stored == nil || stored.Status != MessageStateConfirmed {
		t.Fatalf("expected confirmed delivery after recovery, got %+v", stored)
	}
	if len(stored.TelegramMessageIDs) != 1 || stored.TelegramMessageIDs[0] != 1001 {
		t.Fatalf("expected the original Telegram message ID 1001, got %v", stored.TelegramMessageIDs)
	}
}

func TestDatabaseMigrationFromV2(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to create v2 database: %v", err)
	}
	v2Schema := []string{
		`CREATE TABLE accounts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL UNIQUE,
			max_user_id INTEGER NOT NULL DEFAULT 0,
			first_name TEXT NOT NULL DEFAULT '',
			last_name TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE TABLE chats (
			account_id INTEGER NOT NULL,
			max_chat_id INTEGER NOT NULL,
			type TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			telegram_chat_id INTEGER NOT NULL DEFAULT 0,
			telegram_topic_id INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (account_id, max_chat_id)
		)`,
		`CREATE TABLE contacts (
			account_id INTEGER NOT NULL,
			max_user_id INTEGER NOT NULL,
			first_name TEXT NOT NULL DEFAULT '',
			last_name TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL,
			PRIMARY KEY (account_id, max_user_id)
		)`,
		`CREATE TABLE messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			account_id INTEGER NOT NULL,
			max_chat_id INTEGER NOT NULL,
			max_message_id INTEGER NOT NULL,
			max_sender_id INTEGER NOT NULL,
			direction TEXT NOT NULL,
			telegram_chat_id INTEGER NOT NULL,
			sent_at INTEGER NOT NULL,
			edited_at INTEGER NOT NULL DEFAULT 0,
			deleted_at INTEGER NOT NULL DEFAULT 0,
			UNIQUE (account_id, max_message_id)
		)`,
		`CREATE TABLE message_parts (
			message_id INTEGER NOT NULL,
			position INTEGER NOT NULL,
			telegram_message_id INTEGER NOT NULL,
			PRIMARY KEY (message_id, position)
		)`,
	}
	for _, statement := range v2Schema {
		if _, err := raw.Exec(statement); err != nil {
			t.Fatalf("failed to create v2 schema: %v", err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 2`); err != nil {
		t.Fatalf("failed to set schema version: %v", err)
	}
	raw.Close()

	db, err := NewDatabase(dbPath)
	if err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	defer db.Close()

	var version int
	if err := db.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatalf("failed to read schema version: %v", err)
	}
	if version != SchemaVersion {
		t.Fatalf("expected schema version %d after migration, got %d", SchemaVersion, version)
	}

	accountID, err := db.Account("test")
	if err != nil {
		t.Fatalf("failed to create account: %v", err)
	}
	stored := &StoredMessage{
		AccountID:    accountID,
		MaxChatID:    100,
		MaxMessageID: 5,
		Direction:    DirectionMaxToTelegram,
		Status:       MessageStatePending,
		Payload:      "hello",
	}
	if err := db.SaveMessage(stored); err != nil {
		t.Fatalf("failed to save pending message after migration: %v", err)
	}
	if err := db.ConfirmMessage(stored.ID, -1001, []int64{1001}); err != nil {
		t.Fatalf("failed to confirm message after migration: %v", err)
	}
	loaded := storedMessage(t, db, accountID, 5)
	if loaded == nil || loaded.Status != MessageStateConfirmed || len(loaded.TelegramMessageIDs) != 1 {
		t.Fatalf("unexpected record after migration: %+v", loaded)
	}
}

func TestShutdownDrainsInFlightAndDefersNewMessages(t *testing.T) {
	mock := newMockTelegram(t)
	mock.blockCh = make(chan struct{})

	db := newTestDB(t, filepath.Join(t.TempDir(), "test.db"))
	defer db.Close()
	cfg := newTestConfig(mock.URL())
	bridge := newTestBridge(t, cfg, db)

	go bridge.processMessage(testMessage(1, "in flight"))

	deadline := time.Now().Add(5 * time.Second)
	for mock.receivedCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the in-flight message never reached the mock server")
		}
		time.Sleep(5 * time.Millisecond)
	}

	shutdownDone := make(chan struct{})
	go func() {
		bridge.Shutdown(context.Background())
		close(shutdownDone)
	}()

	select {
	case <-shutdownDone:
		t.Fatal("shutdown finished while a message was still in flight")
	case <-time.After(200 * time.Millisecond):
	}

	close(mock.blockCh)

	select {
	case <-shutdownDone:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish after the in-flight message completed")
	}

	stored := storedMessage(t, db, bridge.accountID, 1)
	if stored == nil || stored.Status != MessageStateConfirmed {
		t.Fatalf("in-flight message must be confirmed before shutdown finishes, got %+v", stored)
	}
	if count := mock.messageCount(); count != 1 {
		t.Fatalf("expected 1 message in Telegram, got %d", count)
	}

	// Messages that arrive after the shutdown are not sent: they are recorded
	// as pending so the next start recovers them.
	bridge.processMessage(testMessage(2, "after shutdown"))

	if count := mock.messageCount(); count != 1 {
		t.Fatalf("no new messages must be sent after shutdown, got %d", count)
	}
	stored = storedMessage(t, db, bridge.accountID, 2)
	if stored == nil || stored.Status != MessageStatePending {
		t.Fatalf("message arrived during shutdown must be recorded as pending, got %+v", stored)
	}
}
