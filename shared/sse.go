package shared

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"video-streaming-server/types"
)

// map of user ID and SessionSSEChannelMap
var GlobalUserSSEConnectionsMap = make(map[types.UserID]types.SessionSSEChannelMap)
var SSEConnectionsMutex sync.RWMutex

func SendEventToUser(userID types.UserID, event string, data any) {
	_ = SendEventToUserWithID(userID, event, "", data)
}

func SendEventToUserByID(userID string, event string, eventID string, data any) bool {
	return SendEventToUserWithID(types.UserID(userID), event, eventID, data)
}

// queueTimeout bounds how long a single status event may block waiting for a
// congested SSE channel to drain. Delivery is best-effort acceleration: the
// database remains the source of truth, so the caller must not treat a
// timed-out delivery as the event being lost for good.
const queueTimeout = 2 * time.Second

// QueueEventToUserByID hands an event to every SSE session of a user and
// reports whether every session accepted it. It blocks briefly when a session
// channel is full so a burst of status changes is buffered instead of dropped.
// accepted is false if at least one session could not take the event within
// queueTimeout; callers should then retry the event rather than ack it.
//
// The read lock is held for the whole fan-out: sessions are removed under the
// write lock and their channels are closed, so sending without the lock could
// panic on a channel closed mid-delivery.
func QueueEventToUserByID(userID string, event string, eventID string, data any) (<-chan struct{}, bool) {
	SSEConnectionsMutex.RLock()
	defer SSEConnectionsMutex.RUnlock()
	userSSEChannelMap, userExists := GlobalUserSSEConnectionsMap[types.UserID(userID)]
	if !userExists || len(userSSEChannelMap.Sessions) == 0 {
		return nil, true
	}

	delivered := make(chan struct{}, 1)
	accepted := true
	for sessionID, channel := range userSSEChannelMap.Sessions {
		message := types.SSEType{ID: eventID, Event: event, Data: data, Delivered: delivered}
		select {
		case channel.EventChannel <- message:
		case <-time.After(queueTimeout):
			log.Printf("could not enqueue event %s for user %s on session %s because the SSE channel stayed full", event, userID, sessionID)
			accepted = false
		}
	}
	return delivered, accepted
}

func SendEventToUserWithID(userID types.UserID, event string, eventID string, data any) bool {
	SSEConnectionsMutex.RLock()
	defer SSEConnectionsMutex.RUnlock()
	userSSEChannelMap, userExists := GlobalUserSSEConnectionsMap[userID]
	if !userExists {
		log.Printf("user %s not found in GlobalUserSSEConnectionsMap", userID)
		return true
	}
	userSessions := userSSEChannelMap.Sessions
	accepted := true
	for sessionID, channel := range userSessions {
		eventData, err := json.Marshal(data)
		if err != nil {
			log.Printf("failed marshalling data for event %s to user %s on session %s", event, userID, sessionID)
			return true
		}
		log.Printf("sending event %s data %s to user %s on session %s", event, eventData, userID, sessionID)

		message := types.SSEType{
			ID:    eventID,
			Event: event,
			Data:  data,
		}
		select {
		case channel.EventChannel <- message:
		default:
			log.Printf("dropping event %s for user %s on session %s because the SSE channel is full", event, userID, sessionID)
			accepted = false
		}
	}
	return accepted
}

func GetSSEChannel(userID types.UserID, sessionID types.SessionID) (types.SSEChannel, bool) {
	SSEConnectionsMutex.RLock()
	defer SSEConnectionsMutex.RUnlock()
	userChannels, exists := GlobalUserSSEConnectionsMap[userID]
	if !exists {
		return types.SSEChannel{}, false
	}
	channel, exists := userChannels.Sessions[sessionID]
	return channel, exists
}
