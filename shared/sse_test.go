package shared

import (
	"testing"
	"time"

	"video-streaming-server/types"
)

// TestQueueEventToUserBlocksOnCongestedChannel pins the fix for the
// "SSE channel full -> event silently dropped" defect. When a session channel
// is full, the event must not be discarded silently; the caller must be told it
// was not accepted so it can retry.
func TestQueueEventToUserBlocksOnCongestedChannel(t *testing.T) {
	user := types.UserID("congested-user")
	session := types.SessionID("s1")
	channel := types.SSEChannel{EventChannel: make(chan types.SSEType, 1)}
	SSEConnectionsMutex.Lock()
	GlobalUserSSEConnectionsMap[user] = types.SessionSSEChannelMap{
		Sessions: map[types.SessionID]types.SSEChannel{session: channel},
	}
	SSEConnectionsMutex.Unlock()
	defer func() {
		SSEConnectionsMutex.Lock()
		delete(GlobalUserSSEConnectionsMap, user)
		SSEConnectionsMutex.Unlock()
	}()

	// Fill the single-slot channel.
	channel.EventChannel <- types.SSEType{Event: "filler"}

	start := time.Now()
	_, accepted := QueueEventToUserByID(string(user), "video_status", "e1", map[string]any{"id": "v"})
	elapsed := time.Since(start)
	if accepted {
		t.Fatalf("event was reported accepted while the channel was full")
	}
	if elapsed < queueTimeout {
		t.Fatalf("congested delivery returned after %v, want it to wait at least %v before declining", elapsed, queueTimeout)
	}

	// Draining the channel lets the next attempt through.
	<-channel.EventChannel
	_, accepted = QueueEventToUserByID(string(user), "video_status", "e2", map[string]any{"id": "v"})
	if !accepted {
		t.Fatalf("event was not accepted after the channel drained")
	}
}

// TestQueueEventToUserWithoutSessionIsAccepted confirms that a user with no
// live session does not make the event look lost: there is simply nothing to
// deliver to, and the durable outbox remains the source of truth.
func TestQueueEventToUserWithoutSessionIsAccepted(t *testing.T) {
	delivered, accepted := QueueEventToUserByID("nobody", "video_status", "e3", map[string]any{"id": "v"})
	if delivered != nil || !accepted {
		t.Fatalf("no-session delivery = (%v, %v); want (nil, true)", delivered, accepted)
	}
}
