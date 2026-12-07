package src

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Bridge struct {
	config       *Config
	client       *Client
	db           *Database
	sender       *TelegramSender
	accountID    int64
	userNames    *SafeMap
	channelNames *SafeIntMap
	chatTitles   *SafeIntMap
	processing   sync.Map
	pendingCIDs  sync.Map

	telegramQueue chan *TelegramJob

	// Delivery lifecycle: while accepting is true, new forwarding tasks are
	// tracked in inflight. Shutdown flips accepting to false (new tasks are
	// recorded as pending for recovery instead of being sent) and waits for
	// inflight to drain before the database is closed.
	stateMu      sync.Mutex
	accepting    bool
	inflight     sync.WaitGroup
	shutdownOnce sync.Once

	log *Logger
}

func NewBridge(cfg *Config, db *Database, accountID int64) *Bridge {
	b := &Bridge{
		config:        cfg,
		client:        NewClient(cfg),
		db:            db,
		sender:        NewTelegramSender(cfg.TGToken, cfg.ChatRoutes, cfg),
		accountID:     accountID,
		userNames:     NewSafeMap(),
		channelNames:  NewSafeIntMap(),
		chatTitles:    NewSafeIntMap(),
		accepting:     true,
		telegramQueue: make(chan *TelegramJob, telegramQueueSize),
		log:           cfg.Logger("bridge"),
	}
	if cfg.TelegramToMax.Enabled {
		go b.runTelegramQueue()
	}
	return b
}

func (b *Bridge) Start() error {
	routes, err := b.db.ChatRoutes(b.accountID)
	if err != nil {
		return fmt.Errorf("failed to load saved routes: %w", err)
	}
	b.sender.AddRoutes(routes)
	b.sender.CheckAutoTopicsChat()

	b.client.OnMessage(b.processMessage)
	b.client.OnEdited(b.handleEditedMessage)
	b.client.OnDeleted(b.handleDeletedMessage)

	b.client.OnDisconnected(func(reason string) {
		b.log.Warnf("Disconnected: %s", reason)
		b.client.ResetOpenChat()
		b.sendDebug(b.config.Formatter.Disconnected(reason))
	})

	b.client.OnAuthenticationFailure(func(err error) {
		b.log.Errorf("MAX session is no longer valid: %v", err)
		b.sendDebug(b.config.Formatter.SessionExpired(err))
	})

	b.client.OnAuthenticationRestored(func() {
		b.log.Infof("MAX session restored")
		b.sendDebug(b.config.Formatter.SessionRestored())
	})

	b.client.OnAfterReconnect(func() {
		b.log.Infof("Reconnected!")
		b.sendDebug(b.config.Formatter.Reconnected())
		b.saveProfile()
		b.client.EmulateWebClient()
		for _, route := range b.sender.GetRoutes() {
			b.syncChatHistory(route.MaxChatID)
		}
	})

	if err := b.client.Start(); err != nil {
		return fmt.Errorf("failed to start client: %w", err)
	}

	me := b.client.GetMe()
	if me == nil {
		return fmt.Errorf("failed to get client info")
	}
	b.log.Infof("Connected as %s (ID: %d)", me.FirstName, me.ID)
	b.saveProfile()

	b.client.EmulateWebClient()

	for _, route := range b.sender.GetRoutes() {
		targetChat := b.client.GetChat(route.MaxChatID)
		if targetChat == nil {
			b.log.Warnf("Chat %d not found", route.MaxChatID)
			continue
		}

		for userID := range targetChat.Participants {
			b.resolveContact(userID)
		}

		b.syncChatHistory(route.MaxChatID)
	}

	b.RecoverPendingMessages()

	return nil
}

// Shutdown stops accepting new forwarding tasks, stops the MAX client, and
// waits for in-flight deliveries to finish (or for ctx to expire). Messages
// that arrive after Shutdown has started are recorded as pending so that the
// next start recovers them instead of losing them.
func (b *Bridge) Shutdown(ctx context.Context) {
	b.shutdownOnce.Do(func() {
		b.log.Infof("Shutting down...")

		b.stateMu.Lock()
		b.accepting = false
		if b.config.TelegramToMax.Enabled {
			close(b.telegramQueue)
		}
		b.stateMu.Unlock()

		if err := b.client.Stop(); err != nil {
			b.log.Warnf("Failed to stop MAX client: %v", err)
		}

		done := make(chan struct{})
		go func() {
			b.inflight.Wait()
			close(done)
		}()

		select {
		case <-done:
			b.log.Infof("All in-flight messages finished")
		case <-ctx.Done():
			b.log.Warnf("Shutdown timed out, some messages may remain undelivered until the next start")
		}
	})
}

func (b *Bridge) saveProfile() {
	if me := b.client.GetMe(); me != nil {
		if err := b.db.UpdateAccountProfile(b.accountID, me); err != nil {
			b.log.Warnf("Failed to save account profile: %v", err)
		}
	}
}

func (b *Bridge) sendDebug(text string) {
	if b.config.TGDebugUserID == 0 {
		return
	}
	if err := b.sender.SendDebugMessage(text, b.config.TGDebugUserID); err != nil {
		b.log.Warnf("Failed to send debug message: %v", err)
	}
}

func messageText(text string, formatted *string) string {
	if formatted != nil {
		return *formatted
	}
	return text
}

func (b *Bridge) buildOutput(message Message, senderName string, deletionTime *int64, notes []string, chatTitle func() string) string {
	f := b.config.Formatter
	timestamp := GetMessageTime(message)
	text := messageText(message.Text, message.FormattedHTMLText)

	if strings.HasPrefix(text, "Добавил") || strings.HasPrefix(text, "Присоединился") || strings.HasPrefix(text, "Создал") {
		return f.Event(NewEventData(f, timestamp, message.ChatID, text, chatTitle))
	}

	data := NewMessageData(f, timestamp, chatTitle)
	data.Sender = EscapeHTML(senderName)
	data.SenderID = message.SenderID
	data.ChatID = message.ChatID
	data.MessageID = message.ID
	data.MessageText = text
	data.Text = text
	data.Notes = notes
	data.Attachments = len(message.Attaches)

	if message.Status == MessageStatusEDITED && message.UpdateTime != nil {
		data.Edited = true
		data.EditTime = f.FormatTime(*message.UpdateTime)
	}

	if deletionTime != nil {
		data.Deleted = true
		data.DeleteTime = f.FormatTime(*deletionTime)
	}

	if linkType, ok := message.Link["type"].(string); ok && linkType == "REPLY" {
		data.Reply = true
	}

	if message.ForwardedMessage != nil {
		fwdSender := ""
		if message.ForwardedMessage.Channel != nil {
			fwdSender = message.ForwardedMessage.Channel.Name
		} else if message.ForwardedMessage.SenderID != nil {
			uid := strconv.Itoa(*message.ForwardedMessage.SenderID)
			fwdSender = b.userNames.GetOrDefault(uid, uid)
		}
		if fwdSender == "" {
			fwdSender = strconv.Itoa(message.ForwardedMessage.ID)
		}
		data.Forwarded = true
		data.ForwardedFrom = EscapeHTML(fwdSender)
		data.ForwardedText = messageText(message.ForwardedMessage.Text, message.ForwardedMessage.FormattedHTMLText)
		data.Text = data.ForwardedText
		data.Attachments += len(message.ForwardedMessage.Attaches)
	}

	return f.Message(data)
}

func (b *Bridge) handleControlMessage(message Message, chatTitle func() string) string {
	if len(message.Attaches) == 0 {
		return ""
	}

	var controlAttach *Attachment
	for i := range message.Attaches {
		attach := message.Attaches[i]
		if attach.Type == AttachmentTypeControl {
			controlAttach = &attach
			break
		}
	}
	if controlAttach == nil {
		return ""
	}

	event := controlAttach.Event
	if event == "" || (event != "add" && event != "joinByLink" && event != "remove" && event != "leave" && event != "new") {
		return ""
	}

	f := b.config.Formatter

	getName := func(uid int) string {
		return EscapeHTML(b.userNames.GetOrDefault(strconv.Itoa(uid), strconv.Itoa(uid)))
	}

	data := EventTextData{Actor: getName(message.SenderID)}

	switch event {
	case "joinByLink":
		userID := message.SenderID
		if controlAttach.UserID != nil {
			userID = *controlAttach.UserID
		}
		data.User = getName(userID)
		data.Users = data.User
		data.Count = 1

	case "add", "remove":
		userIDs := controlAttach.UserIDs
		if len(userIDs) == 0 && event == "remove" && controlAttach.UserID != nil {
			userIDs = []int{*controlAttach.UserID}
		}
		if len(userIDs) == 0 {
			return ""
		}
		names := make([]string, len(userIDs))
		for i, uid := range userIDs {
			names[i] = getName(uid)
		}
		data.User = names[0]
		data.Users = f.JoinList(names)
		data.Count = len(names)

	case "leave", "new":
		data.User = data.Actor
		data.Users = data.Actor
		data.Count = 1
	}

	text := f.EventText(event, data)
	return f.Event(NewEventData(f, GetMessageTime(message), message.ChatID, text, chatTitle))
}

func contactName(contact Contact) string {
	name := strings.TrimSpace(contact.FirstName + " " + contact.LastName)
	if name == "" {
		name = strconv.Itoa(contact.ID)
	}
	return name
}

func (b *Bridge) saveContact(contact Contact) string {
	name := contactName(contact)
	b.userNames.Set(strconv.Itoa(contact.ID), name)
	if err := b.db.SaveContact(b.accountID, contact); err != nil {
		b.log.Warnf("Failed to save contact %d: %v", contact.ID, err)
	}
	return name
}

func (b *Bridge) resolveContact(userID int) string {
	key := strconv.Itoa(userID)
	if name, ok := b.userNames.Get(key); ok {
		return name
	}
	contacts, err := b.client.GetContacts([]int{userID})
	if err == nil && len(contacts) > 0 {
		return b.saveContact(contacts[0])
	}
	if name, ok := b.db.ContactName(b.accountID, userID); ok {
		b.userNames.Set(key, name)
		return name
	}
	b.userNames.Set(key, key)
	return key
}

func (b *Bridge) resolveChatTitle(message Message) string {
	if title, ok := b.chatTitles.Get(message.ChatID); ok {
		return title
	}

	title := ""
	chat := b.client.GetChat(message.ChatID)
	if chat == nil {
		if chats, err := b.client.GetChatInfo([]int{message.ChatID}); err == nil && len(chats) > 0 {
			chat = &chats[0]
		}
	}

	if chat != nil {
		if strings.TrimSpace(chat.Title) != "" {
			title = chat.Title
		} else {
			me := b.client.GetMe()
			for userID := range chat.Participants {
				if me == nil || userID != me.ID {
					title = b.resolveContact(userID)
					break
				}
			}
		}
	}

	if title == "" && message.SenderID != 0 {
		title = b.resolveContact(message.SenderID)
	}

	if title == "" {
		if saved, ok := b.db.ChatTitle(b.accountID, message.ChatID); ok {
			title = saved
		}
	}

	if title == "" {
		return fmt.Sprintf("MAX %d", message.ChatID)
	}

	b.chatTitles.Set(message.ChatID, title)
	record := Chat{ID: message.ChatID, Title: title}
	if chat != nil {
		record.Type = chat.Type
	}
	if err := b.db.SaveChat(b.accountID, record); err != nil {
		b.log.Warnf("Failed to save chat %d: %v", message.ChatID, err)
	}
	return title
}

func (b *Bridge) chatTitleResolver(message Message) func() string {
	return func() string {
		return EscapeHTML(b.resolveChatTitle(message))
	}
}

type mediaSet struct {
	audios         []*MediaFile
	audioDurations []int
	audioFiles     []*MediaFile
	files          []*MediaFile
	images         []*MediaFile
	videos         []*MediaFile
	notes          []string
}

func (m *mediaSet) add(cfg *Config, list *[]*MediaFile, media *MediaFile) bool {
	if media == nil {
		return false
	}
	if media.TooLarge {
		m.notes = append(m.notes, cfg.Formatter.FileTooLarge(media.Size))
		return false
	}
	*list = append(*list, media)
	return true
}

func (b *Bridge) collectAttachments(message Message, attaches []Attachment, media *mediaSet) {
	cfg := b.config
	for _, attach := range attaches {
		switch attach.Type {
		case AttachmentTypeAudio:
			if attach.AudioURL != "" {
				file := DownloadAudio(cfg, attach.AudioURL, attach.AudioID)
				if media.add(cfg, &media.audios, file) {
					dur := 0
					if attach.AudioDuration != nil {
						dur = *attach.AudioDuration
					}
					media.audioDurations = append(media.audioDurations, dur)
				}
			}
		case AttachmentTypeFile:
			url, err := b.client.GetFileLink(attach, message)
			if err == nil {
				file := DownloadFile(cfg, url, attach.FileID, attach.FileName, attach.FileSize)
				if IsAudioFile(attach.FileName) {
					media.add(cfg, &media.audioFiles, file)
				} else {
					media.add(cfg, &media.files, file)
				}
			}
		case AttachmentTypePhoto:
			if attach.BaseURL != "" && attach.PhotoToken != "" {
				media.add(cfg, &media.images, DownloadPhoto(cfg, attach.BaseURL, attach.PhotoToken, attach.PhotoID))
			}
		case AttachmentTypeVideo:
			url, err := b.client.GetVideoLink(attach, message)
			if err == nil {
				media.add(cfg, &media.videos, DownloadVideo(cfg, url, attach.VideoID))
			}
		}
	}
}

func (b *Bridge) telegramChatID(stored *StoredMessage, maxChatID int) int64 {
	if stored.TelegramChatID != 0 {
		return stored.TelegramChatID
	}
	if route := b.sender.FindRoute(maxChatID); route != nil {
		return route.TelegramChatID
	}
	return 0
}

func (b *Bridge) replyTarget(message Message, route *ChatRoute) *int {
	if message.Link == nil {
		return nil
	}
	if linkType, ok := message.Link["type"].(string); !ok || linkType != "REPLY" {
		return nil
	}
	replyMsg, ok := message.Link["message"].(map[string]interface{})
	if !ok {
		return nil
	}
	rid := ParseID(replyMsg["id"])
	if rid == 0 {
		return nil
	}
	stored, _ := b.db.MessageByMaxID(b.accountID, int64(rid))
	if stored == nil {
		return nil
	}
	if stored.TelegramChatID != 0 && stored.TelegramChatID != route.TelegramChatID {
		return nil
	}
	tgID := stored.TelegramMessageID()
	if tgID == 0 {
		return nil
	}
	return &tgID
}

// deliveryKey returns the idempotency key for the primary delivery of a MAX
// message. It is deterministic, so a recovery re-send after a restart uses
// the same key and does not create a duplicate in Telegram.
func (b *Bridge) deliveryKey(maxMessageID int64) string {
	return fmt.Sprintf("m2t-%d-%d", b.accountID, maxMessageID)
}

// savePending writes the write-ahead delivery record before anything is sent
// to Telegram. If the process dies after the send but before the confirm, the
// pending record lets the next start reconcile the delivery instead of
// forwarding the message again blindly.
func (b *Bridge) savePending(message Message, route *ChatRoute, payload string, replyTo *int) (int64, error) {
	stored := &StoredMessage{
		AccountID:      b.accountID,
		MaxChatID:      int64(message.ChatID),
		MaxMessageID:   int64(message.ID),
		MaxSenderID:    int64(message.SenderID),
		Direction:      DirectionMaxToTelegram,
		TelegramChatID: route.TelegramChatID,
		Status:         MessageStatePending,
		Payload:        payload,
		SentAt:         GetMessageTime(message),
	}
	if replyTo != nil {
		stored.ReplyTo = *replyTo
	}
	if err := b.db.SaveMessage(stored); err != nil {
		return 0, err
	}
	return stored.ID, nil
}

// finishDelivery records the outcome of a delivery: on success the full set
// of Telegram message IDs is confirmed atomically; on failure the IDs of the
// segments that were sent are kept and the message is marked for recovery
// instead of being silently dropped.
func (b *Bridge) finishDelivery(pendingID int64, maxMessageID int, route *ChatRoute, ids []int, sendErr error) {
	id64s := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id != 0 {
			id64s = append(id64s, int64(id))
		}
	}

	if sendErr != nil {
		if err := b.db.UpdateMessageParts(pendingID, id64s); err != nil {
			b.log.Errorf("Failed to save partial delivery of message %d: %v", maxMessageID, err)
		}
		if err := b.db.MarkMessageRecovery(pendingID); err != nil {
			b.log.Errorf("Failed to mark message %d for recovery: %v", maxMessageID, err)
		}
		b.log.Errorf("Message %d was not fully delivered to Telegram, it is marked for recovery: %v", maxMessageID, sendErr)
		return
	}

	if err := b.db.ConfirmMessage(pendingID, route.TelegramChatID, id64s); err != nil {
		// The message reached Telegram but the confirm failed: the record
		// stays pending and the next start reconciles it idempotently.
		b.log.Errorf("Failed to confirm delivery of message %d in the database: %v (will be reconciled on restart)", maxMessageID, err)
		return
	}
	b.log.Infof("Message %d delivered to Telegram (%d message(s))", maxMessageID, len(id64s))
}

// RecoverPendingMessages resumes deliveries that were not confirmed: messages
// whose retries were exhausted and messages interrupted by a shutdown or
// crash. Re-sends use the same deterministic idempotency keys, so messages
// that already reached Telegram are not delivered twice.
func (b *Bridge) RecoverPendingMessages() {
	records, err := b.db.UndeliveredMessages(b.accountID)
	if err != nil {
		b.log.Errorf("Failed to load undelivered messages: %v", err)
		return
	}
	if len(records) == 0 {
		return
	}
	b.log.Infof("Recovering %d undelivered message(s)...", len(records))
	for _, stored := range records {
		b.recoverMessage(stored)
	}
}

func (b *Bridge) recoverMessage(stored *StoredMessage) {
	if stored.Direction != DirectionMaxToTelegram {
		return
	}
	route := b.sender.FindRoute(int(stored.MaxChatID))
	if route == nil {
		b.log.Warnf("Cannot recover message %d: no route for MAX chat %d", stored.MaxMessageID, stored.MaxChatID)
		return
	}

	// Prefer the current content of the message in MAX: it also restores
	// media attachments, which are not stored in the delivery record.
	if msg, err := b.client.FindMessage(route.MaxChatID, stored.MaxMessageID, stored.SentAt); err == nil {
		if msg == nil || msg.Status == MessageStatusREMOVED {
			b.log.Infof("Message %d no longer exists in MAX, dropping its delivery record", stored.MaxMessageID)
			b.db.DeleteMessage(stored.ID)
			return
		}
		b.db.DeleteMessage(stored.ID)
		b.processMessage(*msg)
		return
	}

	// The MAX message cannot be re-fetched: resend the stored payload with
	// the same idempotency key.
	if stored.Payload != "" {
		var replyTo *int
		if stored.ReplyTo != 0 {
			reply := stored.ReplyTo
			replyTo = &reply
		}
		telegramChatID := stored.TelegramChatID
		if telegramChatID == 0 {
			telegramChatID = route.TelegramChatID
		}
		ids, err := b.sender.SendText(stored.Payload, int(stored.MaxChatID), replyTo, b.deliveryKey(stored.MaxMessageID))
		if err != nil {
			id64s := make([]int64, 0, len(ids))
			for _, id := range ids {
				if id != 0 {
					id64s = append(id64s, int64(id))
				}
			}
			b.db.UpdateMessageParts(stored.ID, id64s)
			b.db.MarkMessageRecovery(stored.ID)
			b.log.Errorf("Recovery of message %d failed, it remains marked for recovery: %v", stored.MaxMessageID, err)
			return
		}
		id64s := make([]int64, 0, len(ids))
		for _, id := range ids {
			if id != 0 {
				id64s = append(id64s, int64(id))
			}
		}
		if err := b.db.ConfirmMessage(stored.ID, telegramChatID, id64s); err != nil {
			b.log.Errorf("Failed to confirm recovery of message %d: %v", stored.MaxMessageID, err)
			return
		}
		b.log.Infof("Message %d recovered and delivered to Telegram", stored.MaxMessageID)
		return
	}

	b.log.Warnf("Cannot recover message %d: the message is not available in MAX and no payload was stored", stored.MaxMessageID)
}

// savePendingShutdown records a message that arrived while the bridge is
// shutting down, so the next start recovers it instead of losing it.
func (b *Bridge) savePendingShutdown(message Message) {
	if message.CID != nil {
		if _, own := b.pendingCIDs.Load(int64(*message.CID)); own {
			return
		}
	}
	route := b.sender.FindRoute(message.ChatID)
	if route == nil && b.config.AutoTopicsChatID == 0 {
		return
	}
	if existing, _ := b.db.MessageByMaxID(b.accountID, int64(message.ID)); existing != nil {
		return
	}
	stored := &StoredMessage{
		AccountID:    b.accountID,
		MaxChatID:    int64(message.ChatID),
		MaxMessageID: int64(message.ID),
		MaxSenderID:  int64(message.SenderID),
		Direction:    DirectionMaxToTelegram,
		Status:       MessageStatePending,
		SentAt:       GetMessageTime(message),
	}
	if route != nil {
		stored.TelegramChatID = route.TelegramChatID
	}
	if err := b.db.SaveMessage(stored); err != nil {
		b.log.Errorf("Failed to record message %d as pending during shutdown: %v", message.ID, err)
		return
	}
	b.log.Infof("Message %d recorded as pending, it will be delivered on the next start", message.ID)
}

func (b *Bridge) processMessage(message Message) {
	defer func() {
		if r := recover(); r != nil {
			b.log.Errorf("PANIC in ProcessMessage (msgID=%d, chatID=%d): %v", message.ID, message.ChatID, r)
		}
	}()

	b.stateMu.Lock()
	if !b.accepting {
		b.savePendingShutdown(message)
		b.stateMu.Unlock()
		return
	}
	b.inflight.Add(1)
	b.stateMu.Unlock()
	defer b.inflight.Done()

	route := b.sender.FindRoute(message.ChatID)
	if route == nil {
		if b.config.AutoTopicsChatID == 0 {
			return
		}
		title := b.resolveChatTitle(message)
		b.log.Infof("No route for MAX chat %d (%s), creating a new topic", message.ChatID, title)
		created, err := b.sender.CreateAutoRoute(message.ChatID, title)
		if err != nil {
			b.log.Errorf("Failed to create topic for MAX chat %d: %v", message.ChatID, err)
			return
		}
		if err := b.db.SaveChatRoute(b.accountID, *created, title); err != nil {
			b.log.Errorf("Failed to save route for MAX chat %d: %v", message.ChatID, err)
		} else {
			b.log.Infof("Route for MAX chat %d saved to database", message.ChatID)
		}
		route = created
	}

	if message.CID != nil {
		if _, own := b.pendingCIDs.Load(int64(*message.CID)); own {
			b.log.Debugf("Message %d was sent from Telegram, skipping", message.ID)
			return
		}
	}

	if _, busy := b.processing.LoadOrStore(message.ID, struct{}{}); busy {
		b.log.Debugf("Message %d is already being processed, skipping duplicate", message.ID)
		return
	}
	defer b.processing.Delete(message.ID)

	b.log.Debugf("Processing message %d from chat %d (sender %d)", message.ID, message.ChatID, message.SenderID)

	existing, _ := b.db.MessageByMaxID(b.accountID, int64(message.ID))
	if existing != nil {
		if existing.Status == MessageStateConfirmed {
			return
		}
		// A pending or recovery record from an interrupted attempt: take over
		// the delivery. The deterministic idempotency keys keep this safe even
		// if the previous attempt already reached Telegram.
		b.log.Debugf("Message %d has an unfinished delivery record, taking over", message.ID)
		if err := b.db.DeleteMessage(existing.ID); err != nil {
			b.log.Errorf("Failed to replace unfinished delivery record of message %d: %v", message.ID, err)
			return
		}
	}

	b.log.Debugf("Resolving sender contact for message %d", message.ID)
	b.resolveContact(message.SenderID)

	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		b.resolveContact(*message.ForwardedMessage.SenderID)
	}

	if message.ForwardedMessage != nil && message.ForwardedMessage.Channel != nil && message.ForwardedMessage.Channel.ID != 0 {
		channelID := message.ForwardedMessage.Channel.ID
		if _, ok := b.channelNames.Get(channelID); !ok {
			if message.ForwardedMessage.Channel.Name != "" {
				b.channelNames.Set(channelID, message.ForwardedMessage.Channel.Name)
			} else if channelID < 0 {
				if chats, err := b.client.GetChatInfo([]int{channelID}); err == nil && len(chats) > 0 {
					b.channelNames.Set(channelID, chats[0].Title)
				}
			}
		}
	}

	var controlUserIDs []int
	for _, attach := range message.Attaches {
		if attach.Type == AttachmentTypeControl {
			controlUserIDs = append(controlUserIDs, message.SenderID)
			switch attach.Event {
			case "add", "remove":
				controlUserIDs = append(controlUserIDs, attach.UserIDs...)
			case "joinByLink":
				if attach.UserID != nil {
					controlUserIDs = append(controlUserIDs, *attach.UserID)
				}
			}
			break
		}
	}

	if len(controlUserIDs) > 0 {
		uniqueUserIDs := make(map[int]struct{})
		for _, uid := range controlUserIDs {
			uniqueUserIDs[uid] = struct{}{}
		}
		idsToFetch := make([]int, 0, len(uniqueUserIDs))
		for uid := range uniqueUserIDs {
			if _, ok := b.userNames.Get(strconv.Itoa(uid)); !ok {
				idsToFetch = append(idsToFetch, uid)
			}
		}
		if len(idsToFetch) > 0 {
			contacts, err := b.client.GetContacts(idsToFetch)
			if err == nil {
				for _, contact := range contacts {
					b.saveContact(contact)
				}
			} else {
				b.log.Warnf("Failed to fetch contacts for control message: %v", err)
			}
		}
	}

	chatTitle := b.chatTitleResolver(message)

	if controlOutput := b.handleControlMessage(message, chatTitle); controlOutput != "" {
		pendingID, err := b.savePending(message, route, controlOutput, nil)
		if err != nil {
			b.log.Errorf("Failed to save pending record for control message %d: %v", message.ID, err)
			return
		}
		ids, sendErr := b.sender.SendText(controlOutput, message.ChatID, nil, b.deliveryKey(int64(message.ID)))
		b.finishDelivery(pendingID, message.ID, route, ids, sendErr)
		b.client.MarkAsRead(message)
		return
	}

	media := &mediaSet{}
	b.collectAttachments(message, message.Attaches, media)
	if message.ForwardedMessage != nil {
		b.collectAttachments(message, message.ForwardedMessage.Attaches, media)
	}
	audios, audioDurations, audioFiles := media.audios, media.audioDurations, media.audioFiles
	files, images, videos := media.files, media.images, media.videos

	senderName := b.userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))
	output := b.buildOutput(message, senderName, nil, media.notes, chatTitle)

	replyToMsgID := b.replyTarget(message, route)

	hasMediaFiles := len(images) > 0 || len(videos) > 0 || len(files) > 0
	hasAudio := len(audios) > 0
	hasAudioFiles := len(audioFiles) > 0

	b.log.Debugf("Sending message %d to Telegram (hasMedia=%v, audioCount=%d, audioFileCount=%d)", message.ID, hasMediaFiles, len(audios), len(audioFiles))

	pendingID, err := b.savePending(message, route, output, replyToMsgID)
	if err != nil {
		b.log.Errorf("Failed to save pending record for message %d: %v", message.ID, err)
		return
	}

	key := b.deliveryKey(int64(message.ID))
	var ids []int
	var sendErr error

	if !hasMediaFiles && !hasAudio && !hasAudioFiles {
		ids, sendErr = b.sender.SendText(output, message.ChatID, replyToMsgID, key)
	} else {
		if hasMediaFiles {
			allFiles := append(append([]*MediaFile{}, images...), append(videos, files...)...)
			caption := output
			if hasAudio || hasAudioFiles {
				caption = ""
			}
			mediaGroupIDs, err := b.sender.SendMediaGroup(allFiles, caption, message.ChatID, replyToMsgID, key+"/mg")
			ids = append(ids, mediaGroupIDs...)
			if err != nil {
				b.log.Errorf("Failed to send media group to Telegram: %v", err)
				sendErr = err
			}
		}

		if hasAudioFiles {
			for i, audioFile := range audioFiles {
				caption := ""
				if !hasMediaFiles && !hasAudio {
					caption = output
				}
				audioMsgID, err := b.sender.SendAudio(audioFile, caption, message.ChatID, replyToMsgID, fmt.Sprintf("%s/au%d", key, i))
				if err != nil {
					b.log.Errorf("Failed to send audio file to Telegram: %v", err)
					if sendErr == nil {
						sendErr = err
					}
					continue
				}
				ids = append(ids, audioMsgID)
			}
		}

		if hasAudio {
			for i, audio := range audios {
				dur := 0
				if i < len(audioDurations) {
					dur = audioDurations[i]
				}
				voiceMsgID, err := b.sender.SendVoice(audio, message.ChatID, replyToMsgID, dur, fmt.Sprintf("%s/vo%d", key, i))
				if err != nil {
					b.log.Errorf("Failed to send voice to Telegram: %v", err)
					if sendErr == nil {
						sendErr = err
					}
					continue
				}
				ids = append(ids, voiceMsgID)
			}
		}

		if hasAudio || (hasAudioFiles && hasMediaFiles) {
			textIDs, err := b.sender.SendText(output, message.ChatID, nil, key+"/cap")
			ids = append(ids, textIDs...)
			if err != nil {
				b.log.Errorf("Failed to send audio caption message to Telegram: %v", err)
				if sendErr == nil {
					sendErr = err
				}
			}
		}
	}

	b.finishDelivery(pendingID, message.ID, route, ids, sendErr)
	b.client.MarkAsRead(message)
}

func hasAttachments(message Message) bool {
	if len(message.Attaches) > 0 {
		return true
	}
	return message.ForwardedMessage != nil && len(message.ForwardedMessage.Attaches) > 0
}

func (b *Bridge) editOutput(chatID int64, tgMsgID int, output string, message Message) error {
	if hasAttachments(message) {
		if err := b.sender.EditMessageCaption(chatID, tgMsgID, output); err == nil {
			return nil
		}
	}
	return b.sender.EditMessageText(chatID, tgMsgID, output)
}

// beginTask registers an in-flight background task. It returns false when
// the bridge is shutting down and the task must not be started.
func (b *Bridge) beginTask() bool {
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	if !b.accepting {
		return false
	}
	b.inflight.Add(1)
	return true
}

// editSegments synchronizes an edited text message with all of its Telegram
// segments: existing segments are edited, extra segments are deleted, and
// missing segments are sent. The stored segment list is updated accordingly.
func (b *Bridge) editSegments(chatID int64, stored *StoredMessage, parts []string, message Message) error {
	ids := stored.TelegramMessageIDs
	editTime := GetMessageTime(message)
	if message.UpdateTime != nil {
		editTime = *message.UpdateTime
	}

	var firstErr error
	shared := min(len(parts), len(ids))
	for i := 0; i < shared; i++ {
		if err := b.sender.EditMessageText(chatID, int(ids[i]), parts[i]); err != nil {
			b.log.Errorf("Failed to edit segment %d (TG ID %d) of message %d: %v", i, ids[i], message.ID, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	newIDs := append([]int64{}, ids[:shared]...)

	if len(parts) > len(ids) {
		for i := len(ids); i < len(parts); i++ {
			segmentKey := fmt.Sprintf("%s/e%d/%d", b.deliveryKey(stored.MaxMessageID), editTime, i)
			sent, err := b.sender.SendText(parts[i], message.ChatID, nil, segmentKey)
			if err != nil {
				b.log.Errorf("Failed to send new segment %d of edited message %d: %v", i, message.ID, err)
				if firstErr == nil {
					firstErr = err
				}
				break
			}
			for _, id := range sent {
				if id != 0 {
					newIDs = append(newIDs, int64(id))
				}
			}
		}
	} else if len(parts) < len(ids) {
		for i := len(parts); i < len(ids); i++ {
			if err := b.sender.DeleteMessage(chatID, int(ids[i])); err != nil {
				b.log.Errorf("Failed to delete extra segment %d (TG ID %d) of edited message %d: %v", i, ids[i], message.ID, err)
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
		}
	}

	if err := b.db.UpdateMessageParts(stored.ID, newIDs); err != nil {
		b.log.Errorf("Failed to update segments of message %d in the database: %v", message.ID, err)
	}
	return firstErr
}

func (b *Bridge) handleEditedMessage(message Message) {
	if !b.beginTask() {
		return
	}
	defer b.inflight.Done()

	if b.sender.FindRoute(message.ChatID) == nil {
		return
	}

	stored, err := b.db.MessageByMaxID(b.accountID, int64(message.ID))
	if err != nil || stored == nil {
		b.log.Debugf("Edited message %d not found in database", message.ID)
		return
	}

	if stored.Direction == DirectionTelegramToMax {
		b.log.Debugf("Edited message %d was sent from Telegram, skipping", message.ID)
		return
	}

	tgMsgID := stored.TelegramMessageID()
	chatID := b.telegramChatID(stored, message.ChatID)
	if tgMsgID == 0 || chatID == 0 {
		b.log.Warnf("Edited message %d has no Telegram message in database, skipping", message.ID)
		return
	}

	b.resolveContact(message.SenderID)
	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		b.resolveContact(*message.ForwardedMessage.SenderID)
	}

	senderName := b.userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))
	output := b.buildOutput(message, senderName, nil, nil, b.chatTitleResolver(message))

	var editErr error
	if !hasAttachments(message) {
		// A long message is (or was) split into several Telegram messages:
		// the edit must be applied to every segment.
		parts, partsErr := b.sender.textParts(output)
		if partsErr == nil && (len(parts) > 1 || len(stored.TelegramMessageIDs) > 1) {
			editErr = b.editSegments(chatID, stored, parts, message)
		} else {
			editErr = b.editOutput(chatID, tgMsgID, output, message)
		}
	} else {
		editErr = b.editOutput(chatID, tgMsgID, output, message)
	}
	if editErr != nil {
		b.log.Errorf("Failed to edit message %d in Telegram: %v", message.ID, editErr)
		return
	}

	b.log.Infof("Message %d edited in Telegram", message.ID)
	editTime := GetMessageTime(message)
	if message.UpdateTime != nil {
		editTime = *message.UpdateTime
	}
	if editTime > 0 {
		b.db.MarkMessageEdited(stored.ID, editTime)
	}
}

func (b *Bridge) deleteTelegramMessages(chatID int64, stored *StoredMessage) {
	for _, id := range stored.TelegramMessageIDs {
		if err := b.sender.DeleteMessage(chatID, int(id)); err != nil {
			b.log.Errorf("Failed to delete message %d (TG ID %d) in Telegram: %v", stored.MaxMessageID, id, err)
		}
	}
	b.db.DeleteMessage(stored.ID)
}

func (b *Bridge) handleDeletedMessage(message Message) {
	if !b.beginTask() {
		return
	}
	defer b.inflight.Done()

	if b.sender.FindRoute(message.ChatID) == nil {
		return
	}

	stored, err := b.db.MessageByMaxID(b.accountID, int64(message.ID))
	if err != nil || stored == nil {
		b.log.Debugf("Deleted message %d not found in database", message.ID)
		return
	}

	tgMsgID := stored.TelegramMessageID()
	chatID := b.telegramChatID(stored, message.ChatID)
	if tgMsgID == 0 || chatID == 0 {
		b.log.Warnf("Deleted message %d has no Telegram message in database, skipping", message.ID)
		return
	}

	if stored.Direction == DirectionTelegramToMax {
		if b.config.SaveDeleted {
			b.db.MarkMessageDeleted(stored.ID, time.Now().Unix())
			b.log.Infof("Message %d sent from Telegram was deleted in MAX", message.ID)
			return
		}
		b.deleteTelegramMessages(chatID, stored)
		b.log.Infof("Message %d sent from Telegram was deleted in MAX and Telegram", message.ID)
		return
	}

	if !b.config.SaveDeleted {
		b.deleteTelegramMessages(chatID, stored)
		b.log.Infof("Message %d deleted from Telegram and database", message.ID)
		return
	}

	b.resolveContact(message.SenderID)
	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		b.resolveContact(*message.ForwardedMessage.SenderID)
	}

	senderName := b.userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))

	deletionTimestamp := time.Now().Unix()
	if message.UpdateTime != nil {
		deletionTimestamp = *message.UpdateTime
	}

	output := b.buildOutput(message, senderName, &deletionTimestamp, nil, b.chatTitleResolver(message))

	if err := b.editOutput(chatID, tgMsgID, output, message); err != nil {
		b.log.Errorf("Failed to edit deleted message %d in Telegram: %v", message.ID, err)
		return
	}
	b.db.MarkMessageDeleted(stored.ID, deletionTimestamp)
	b.log.Infof("Message %d marked as deleted (edited with marker)", message.ID)
}

func (b *Bridge) syncChatHistory(chatID int) {
	b.log.Infof("Starting chat history synchronization for chat %d...", chatID)

	b.client.OpenChat(chatID)
	messages, err := b.client.GetMessages(chatID, b.config.SyncHistoryDepth, 0, nil)
	if err != nil {
		b.log.Errorf("Failed to get chat history: %v", err)
		return
	}

	for _, msg := range messages {
		if msg.Status == MessageStatusREMOVED {
			continue
		}

		stored, _ := b.db.MessageByMaxID(b.accountID, int64(msg.ID))
		if stored == nil {
			b.log.Infof("Found historical message %d, sending to Telegram", msg.ID)
			b.processMessage(msg)
			continue
		}

		if stored.Status != MessageStateConfirmed {
			// The delivery of this message was never confirmed: finish it.
			// Idempotency keys make the re-send safe if the first attempt
			// already reached Telegram.
			b.log.Infof("Message %d has an unfinished delivery, completing it", msg.ID)
			if err := b.db.DeleteMessage(stored.ID); err != nil {
				b.log.Errorf("Failed to replace unfinished delivery record of message %d: %v", msg.ID, err)
				continue
			}
			b.processMessage(msg)
			continue
		}

		if msg.Status == MessageStatusEDITED {
			updateTime := GetMessageTime(msg)
			if msg.UpdateTime != nil {
				updateTime = *msg.UpdateTime
			}
			if updateTime > stored.EditedAt {
				b.log.Infof("Message %d was edited, updating in Telegram", msg.ID)
				b.handleEditedMessage(msg)
			}
		}
	}

	b.log.Infof("Chat history synchronization completed.")
}
