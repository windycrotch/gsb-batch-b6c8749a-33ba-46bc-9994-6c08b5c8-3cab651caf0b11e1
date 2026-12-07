package src

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"testing"
)

// mockTgMessage is a message stored by the mock Telegram server.
type mockTgMessage struct {
	ID     int
	ChatID int64
	Text   string
	Key    string
}

type mockTgEdit struct {
	ChatID    int64
	MessageID int
	Text      string
}

type mockTgDelete struct {
	ChatID    int64
	MessageID int
}

// mockTelegram is a local imitation of the Telegram Bot API used by the
// delivery tests. It stores every sent message, records edits and deletes,
// honors the idempotency key header (a repeated request with a known key
// returns the recorded response without side effects), and supports failure
// injection: dropped responses, rate limiting and total failures.
type mockTelegram struct {
	server *httptest.Server

	mu         sync.Mutex
	nextID     int
	messages   []*mockTgMessage
	edits      []mockTgEdit
	deletes    []mockTgDelete
	received   int
	idempotent map[string]string

	dropNext      int
	rateLimitNext int
	failAll       bool
	blockCh       chan struct{}
	onStored      func()
}

func newMockTelegram(t *testing.T) *mockTelegram {
	t.Helper()
	m := &mockTelegram{
		nextID:     1000,
		idempotent: map[string]string{},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockTelegram) URL() string {
	return m.server.URL
}

func (m *mockTelegram) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	key := r.Header.Get(IdempotencyKeyHeader)
	method := path.Base(r.URL.Path)

	m.mu.Lock()
	m.received++
	if key != "" {
		if recorded, ok := m.idempotent[key]; ok {
			m.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(recorded))
			return
		}
	}
	m.mu.Unlock()

	switch method {
	case "sendMessage":
		m.handleSendMessage(w, body, key)
	case "editMessageText", "editMessageCaption":
		var req struct {
			ChatID    int64  `json:"chat_id"`
			MessageID int    `json:"message_id"`
			Text      string `json:"text"`
			Caption   string `json:"caption"`
		}
		json.Unmarshal(body, &req)
		text := req.Text
		if text == "" {
			text = req.Caption
		}
		m.mu.Lock()
		m.edits = append(m.edits, mockTgEdit{ChatID: req.ChatID, MessageID: req.MessageID, Text: text})
		m.mu.Unlock()
		writeMockJSON(w, `{"ok":true,"result":true}`)
	case "deleteMessage":
		var req struct {
			ChatID    int64 `json:"chat_id"`
			MessageID int   `json:"message_id"`
		}
		json.Unmarshal(body, &req)
		m.mu.Lock()
		m.deletes = append(m.deletes, mockTgDelete{ChatID: req.ChatID, MessageID: req.MessageID})
		m.mu.Unlock()
		writeMockJSON(w, `{"ok":true,"result":true}`)
	case "getChat":
		writeMockJSON(w, `{"ok":true,"result":{"id":-1001,"title":"Test","is_forum":true}}`)
	case "createForumTopic":
		m.mu.Lock()
		m.nextID++
		id := m.nextID
		m.mu.Unlock()
		writeMockJSON(w, fmt.Sprintf(`{"ok":true,"result":{"message_thread_id":%d}}`, id))
	default:
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"ok":false,"error_code":404,"description":"unknown method"}`))
	}
}

func (m *mockTelegram) handleSendMessage(w http.ResponseWriter, body []byte, key string) {
	m.mu.Lock()
	if m.failAll {
		m.mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"ok":false,"error_code":500,"description":"internal error"}`))
		return
	}
	block := m.blockCh
	m.mu.Unlock()

	if block != nil {
		<-block
	}

	var req struct {
		ChatID int64  `json:"chat_id"`
		Text   string `json:"text"`
	}
	json.Unmarshal(body, &req)

	m.mu.Lock()
	m.nextID++
	id := m.nextID
	m.messages = append(m.messages, &mockTgMessage{ID: id, ChatID: req.ChatID, Text: req.Text, Key: key})
	onStored := m.onStored
	response := fmt.Sprintf(`{"ok":true,"result":{"message_id":%d}}`, id)
	if key != "" {
		m.idempotent[key] = response
	}
	drop := m.dropNext > 0
	if drop {
		m.dropNext--
	}
	rateLimit := m.rateLimitNext > 0
	if rateLimit {
		m.rateLimitNext--
	}
	m.mu.Unlock()

	if onStored != nil {
		onStored()
	}

	switch {
	case drop:
		// The message was stored, but the response never reaches the client.
		if hijacker, ok := w.(http.Hijacker); ok {
			if conn, _, err := hijacker.Hijack(); err == nil {
				conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
	case rateLimit:
		// The message was stored, but the client is told to retry later.
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":0}}`))
	default:
		writeMockJSON(w, response)
	}
}

func writeMockJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(body))
}

func (m *mockTelegram) receivedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.received
}

func (m *mockTelegram) setFailAll(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failAll = fail
}

func (m *mockTelegram) setOnStored(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onStored = fn
}

func (m *mockTelegram) chatMessages(chatID int64) []*mockTgMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	var result []*mockTgMessage
	for _, msg := range m.messages {
		if msg.ChatID == chatID {
			result = append(result, msg)
		}
	}
	return result
}

func (m *mockTelegram) messageCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.messages)
}

func (m *mockTelegram) allEdits() []mockTgEdit {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockTgEdit{}, m.edits...)
}

func (m *mockTelegram) allDeletes() []mockTgDelete {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockTgDelete{}, m.deletes...)
}
