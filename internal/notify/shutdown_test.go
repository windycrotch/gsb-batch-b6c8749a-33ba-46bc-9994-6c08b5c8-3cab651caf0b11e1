package notify

import (
	"context"
	"testing"
	"time"
)

// blockingSender blocks Send until released, so a test can hold a dispatch in
// flight and exercise Wait/WaitTimeout.
type blockingSender struct {
	release chan struct{}
}

func (b *blockingSender) Send(_ context.Context, _ Event) error {
	<-b.release
	return nil
}

func TestWaitTimeoutNilManagerIsImmediate(t *testing.T) {
	var m *Manager
	if !m.WaitTimeout(time.Millisecond) {
		t.Fatal("nil manager should report sends complete")
	}
}

func TestWaitTimeoutReturnsFalseWhenSendBlocked(t *testing.T) {
	mock := &blockingSender{release: make(chan struct{})}
	m := newTestManagerWithSender(mock)
	ctx := context.Background()

	// Establish baseline, then trigger a down event that dispatches async.
	m.HandleResult(ctx, makeResult("blocked", true))
	sendFailures(m, ctx, "blocked", consecutiveFailThreshold)

	if ok := m.WaitTimeout(20 * time.Millisecond); ok {
		t.Fatal("expected WaitTimeout to return false while a send is blocked")
	}

	close(mock.release)
	if ok := m.WaitTimeout(2 * time.Second); !ok {
		t.Fatal("expected WaitTimeout to return true once the send completes")
	}
}

// newTestManagerWithSender wires a Manager around an arbitrary Sender.
func newTestManagerWithSender(s Sender) *Manager {
	return &Manager{
		webhooks: []webhook{{
			sender:   s,
			events:   map[EventType]bool{EventCheckDown: true, EventCheckUp: true, EventBudgetViolation: true, EventCertExpiring: true},
			cooldown: 0,
		}},
		sem:          make(chan struct{}, maxConcurrentSends),
		checkStates:  make(map[string]bool),
		failCounts:   make(map[string]int),
		notifiedDown: make(map[string]bool),
		budgetStates: make(map[string]bool),
		certStates:   make(map[string]Severity),
		lastSent:     make(map[string]time.Time),
	}
}
