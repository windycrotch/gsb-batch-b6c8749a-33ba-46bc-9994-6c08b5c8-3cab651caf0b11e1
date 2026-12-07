package src

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// IdempotencyKeyHeader carries a client-generated key that makes send
// requests re-entrant: a Telegram Bot API server (or a local proxy in front
// of it) that understands the header returns the recorded response of the
// first attempt instead of creating a duplicate message when a retry of a
// request that already succeeded server-side arrives. Servers that do not
// understand the header (including the public Bot API) ignore it.
const IdempotencyKeyHeader = "X-Max2tg-Idempotency-Key"

type TelegramSender struct {
	botToken       string
	routes         []ChatRoute
	maxRetries     int
	baseRetryDelay time.Duration
	config         *Config
	httpClient     *http.Client
	uploadClient   *http.Client
	routesMu       sync.RWMutex
	autoRouteMu    sync.Mutex
	sleepFunc      func(time.Duration)
	log            *Logger
}

func NewTelegramSender(botToken string, routes []ChatRoute, cfg *Config) *TelegramSender {
	log := cfg.Logger("telegram")
	tgProxy := GetTelegramProxy(cfg)
	httpClient, err := BuildHTTPClientWithProxy(tgProxy, 30*time.Second)
	if err != nil {
		log.Warnf("Failed to configure Telegram proxy, using direct connection: %v", err)
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	if tgProxy != nil {
		log.Infof("Telegram HTTP client configured with SOCKS5 proxy %s:%d", tgProxy.Host, tgProxy.Port)
	}

	uploadTimeout := mediaTimeout(cfg.GetTelegramFileSizeLimit())
	uploadClient, err := BuildHTTPClientWithProxy(tgProxy, uploadTimeout)
	if err != nil {
		uploadClient = &http.Client{Timeout: uploadTimeout}
	}

	return &TelegramSender{
		botToken:       botToken,
		routes:         append([]ChatRoute{}, routes...),
		maxRetries:     cfg.MaxRetries,
		baseRetryDelay: cfg.BaseRetryDelay,
		config:         cfg,
		httpClient:     httpClient,
		uploadClient:   uploadClient,
		log:            log,
	}
}

type RateLimitError struct {
	RetryAfter int
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("rate limited, retry after %d seconds", e.RetryAfter)
}

func isRateLimitError(body string) (*RateLimitError, bool) {
	var resp struct {
		OK          bool   `json:"ok"`
		ErrorCode   int    `json:"error_code"`
		Description string `json:"description"`
		Parameters  struct {
			RetryAfter int `json:"retry_after"`
		} `json:"parameters"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		return nil, false
	}
	if resp.ErrorCode == 429 {
		retryAfter := resp.Parameters.RetryAfter
		return &RateLimitError{RetryAfter: retryAfter + 1}, true
	}
	return nil, false
}

func (s *TelegramSender) checkLength(text string, isCaption bool) (string, bool) {
	return CheckAndHandleMessageLength(s.log, text, isCaption, s.config.TruncateLongMessages)
}

func (s *TelegramSender) apiURL(method string) string {
	return fmt.Sprintf("%s/bot%s/%s", s.config.TelegramAPIURL, s.botToken, method)
}

func (s *TelegramSender) sleep(d time.Duration) {
	if s.sleepFunc != nil {
		s.sleepFunc(d)
		return
	}
	time.Sleep(d)
}

// postJSON sends a JSON request to the Bot API with retries and returns the
// response body of a successful (HTTP 200) response. Rate limiting (HTTP 429)
// and transient errors are retried with backoff. When key is not empty, every
// attempt carries the same idempotency key, so a retry of a request that was
// already processed server-side does not create a duplicate.
func (s *TelegramSender) postJSON(method string, payload map[string]interface{}, key string) ([]byte, error) {
	jsonData, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	var lastErr error

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if attempt > 0 {
			retryDelay := s.baseRetryDelay * time.Duration(1<<uint(attempt-1))
			s.log.Warnf("Retrying %s (attempt %d/%d) after %v: %v", method, attempt+1, s.maxRetries, retryDelay, lastErr)
			s.sleep(retryDelay)
		}

		req, err := http.NewRequest(http.MethodPost, s.apiURL(method), bytes.NewReader(jsonData))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set(IdempotencyKeyHeader, key)
		}

		resp, err := s.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusTooManyRequests {
			if rateLimitErr, ok := isRateLimitError(string(body)); ok {
				s.log.Warnf("Rate limited by Telegram, waiting %d seconds", rateLimitErr.RetryAfter)
				s.sleep(time.Duration(rateLimitErr.RetryAfter) * time.Second)
				lastErr = rateLimitErr
				continue
			}
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		return body, nil
	}

	return nil, fmt.Errorf("telegram request %s failed after %d attempts: %w", method, s.maxRetries, lastErr)
}

func (s *TelegramSender) FindRoute(maxChatID int) *ChatRoute {
	s.routesMu.RLock()
	defer s.routesMu.RUnlock()
	for i := range s.routes {
		if s.routes[i].MaxChatID == maxChatID {
			route := s.routes[i]
			return &route
		}
	}
	return nil
}

func (s *TelegramSender) FindTelegramRoute(chatID int64, topicID int) *ChatRoute {
	s.routesMu.RLock()
	defer s.routesMu.RUnlock()
	for i := range s.routes {
		if s.routes[i].TelegramChatID == chatID && s.routes[i].TelegramTopicID == topicID {
			route := s.routes[i]
			return &route
		}
	}
	return nil
}

func (s *TelegramSender) GetRoutes() []ChatRoute {
	s.routesMu.RLock()
	defer s.routesMu.RUnlock()
	return append([]ChatRoute{}, s.routes...)
}

func (s *TelegramSender) AddRoutes(routes []ChatRoute) {
	s.routesMu.Lock()
	defer s.routesMu.Unlock()
	for _, route := range routes {
		exists := false
		for _, current := range s.routes {
			if current.MaxChatID == route.MaxChatID {
				exists = true
				break
			}
		}
		if !exists {
			s.routes = append(s.routes, route)
		}
	}
}

func (s *TelegramSender) CreateAutoRoute(maxChatID int, title string) (*ChatRoute, error) {
	s.autoRouteMu.Lock()
	defer s.autoRouteMu.Unlock()

	if route := s.FindRoute(maxChatID); route != nil {
		return route, nil
	}

	topicName := title
	if s.config.Formatter != nil {
		topicName = s.config.Formatter.TopicTitle(title, maxChatID)
	}

	topicID, err := s.CreateForumTopic(s.config.AutoTopicsChatID, topicName, fmt.Sprintf("m2tg-topic-%d-%d", s.config.AutoTopicsChatID, maxChatID))
	if err != nil {
		return nil, err
	}

	route := ChatRoute{
		MaxChatID:       maxChatID,
		TelegramChatID:  s.config.AutoTopicsChatID,
		TelegramTopicID: topicID,
	}

	s.routesMu.Lock()
	s.routes = append(s.routes, route)
	s.routesMu.Unlock()

	return &route, nil
}

func (s *TelegramSender) CreateForumTopic(chatID int64, name string, key string) (int, error) {
	name = strings.Join(strings.Fields(name), " ")
	if runes := []rune(name); len(runes) > 128 {
		name = string(runes[:128])
	}
	if name == "" {
		name = "MAX"
	}

	payload := map[string]interface{}{
		"chat_id": chatID,
		"name":    name,
	}

	body, err := s.postJSON("createForumTopic", payload, key)
	if err != nil {
		return 0, err
	}

	var result struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageThreadID int `json:"message_thread_id"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, err
	}
	if !result.OK || result.Result.MessageThreadID == 0 {
		return 0, fmt.Errorf("telegram API returned not OK")
	}

	s.log.Infof("Created forum topic '%s' with ID %d in chat %d", name, result.Result.MessageThreadID, chatID)
	return result.Result.MessageThreadID, nil
}

func (s *TelegramSender) CheckAutoTopicsChat() {
	chatID := s.config.AutoTopicsChatID
	if chatID == 0 {
		return
	}

	jsonData, err := json.Marshal(map[string]interface{}{"chat_id": chatID})
	if err != nil {
		return
	}

	resp, err := s.httpClient.Post(s.apiURL("getChat"), "application/json", bytes.NewReader(jsonData))
	if err != nil {
		s.log.Warnf("Failed to check auto topics chat %d: %v", chatID, err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var result struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
		Result      struct {
			Title   string `json:"title"`
			IsForum bool   `json:"is_forum"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &result); err != nil || !result.OK {
		s.log.Warnf("Auto topics chat %d is not available: %s", chatID, string(body))
		return
	}

	if !result.Result.IsForum {
		s.log.Warnf("Topics are not enabled in auto topics chat %d (%s), new topics cannot be created", chatID, result.Result.Title)
		return
	}

	s.log.Infof("Auto topics enabled in chat %d (%s)", chatID, result.Result.Title)
}

// textParts prepares the list of message texts to send for the given output.
// Messages that fit the Telegram limit are sent as-is. Longer messages are
// truncated when truncate_long_messages is enabled, and split into several
// messages otherwise, so no content is silently dropped.
func (s *TelegramSender) textParts(text string) ([]string, error) {
	if CountVisibleCharacters(text) <= TelegramMessageLimit {
		return []string{text}, nil
	}
	if s.config.TruncateLongMessages {
		truncated, _ := TruncateMessage(text, false)
		s.log.Warnf("Message was truncated to fit Telegram limits")
		return []string{truncated}, nil
	}
	parts := SplitHTMLMessage(text, TelegramMessageLimit)
	s.log.Warnf("Message is too long, splitting it into %d messages", len(parts))
	return parts, nil
}

// sendTextPart sends a single text message that already fits the Telegram
// limit and returns its message ID.
func (s *TelegramSender) sendTextPart(route *ChatRoute, text string, replyToMessageID *int, key string) (int, error) {
	payload := map[string]interface{}{
		"chat_id":    route.TelegramChatID,
		"text":       text,
		"parse_mode": "HTML",
	}
	if route.TelegramTopicID > 0 {
		payload["message_thread_id"] = route.TelegramTopicID
	}
	if replyToMessageID != nil {
		payload["reply_parameters"] = replyParameters(*replyToMessageID)
	}

	startTime := time.Now()
	body, err := s.postJSON("sendMessage", payload, key)
	if err != nil {
		return 0, err
	}

	var result struct {
		OK     bool `json:"ok"`
		Result struct {
			MessageID int `json:"message_id"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, err
	}
	if !result.OK {
		return 0, fmt.Errorf("telegram API returned not OK")
	}

	s.log.Debugf("Message sent in %v", time.Since(startTime))
	return result.Result.MessageID, nil
}

// SendText sends a text message to the routed Telegram chat, splitting it
// into several messages when it exceeds the Telegram limit (and truncation is
// disabled). It returns the IDs of all sent messages in order. When an error
// occurs after some parts were already sent, the IDs of the sent parts are
// returned together with the error. Every part is sent with an idempotency
// key derived from key, so retries and recovery re-sends do not duplicate
// messages that already reached Telegram.
func (s *TelegramSender) SendText(text string, maxChatID int, replyToMessageID *int, key string) ([]int, error) {
	route := s.FindRoute(maxChatID)
	if route == nil {
		return nil, fmt.Errorf("no route found for MAX chat ID %d", maxChatID)
	}

	parts, err := s.textParts(text)
	if err != nil {
		return nil, err
	}

	ids := make([]int, 0, len(parts))
	for i, part := range parts {
		partKey := key
		if key != "" && len(parts) > 1 {
			partKey = fmt.Sprintf("%s/t%d", key, i)
		}
		var reply *int
		if i == 0 {
			reply = replyToMessageID
		}
		id, err := s.sendTextPart(route, part, reply, partKey)
		if id != 0 {
			ids = append(ids, id)
		}
		if err != nil {
			return ids, err
		}
	}
	return ids, nil
}

// SendMessage sends a single text message and returns its ID. It is a
// convenience wrapper around SendText for messages that are known to be short
// (debug and error notifications).
func (s *TelegramSender) SendMessage(text string, maxChatID int, replyToMessageID *int) (int, error) {
	ids, err := s.SendText(text, maxChatID, replyToMessageID, "")
	if len(ids) > 0 {
		return ids[0], err
	}
	return 0, err
}

func (s *TelegramSender) SendMediaGroup(files []*MediaFile, caption string, maxChatID int, replyToMessageID *int, key string) ([]int, error) {
	route := s.FindRoute(maxChatID)
	if route == nil {
		return nil, fmt.Errorf("no route found for MAX chat ID %d", maxChatID)
	}

	if caption != "" {
		processedCaption, shouldSend := s.checkLength(caption, true)
		if !shouldSend {
			return nil, fmt.Errorf("caption too long and truncation disabled")
		}
		caption = processedCaption
	}

	var lastErr error

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if attempt > 0 {
			retryDelay := s.baseRetryDelay * time.Duration(1<<uint(attempt-1))
			s.log.Warnf("Retrying SendMediaGroup (attempt %d/%d) after %v: %v", attempt+1, s.maxRetries, retryDelay, lastErr)
			s.sleep(retryDelay)
		}

		startTime := time.Now()

		url := s.apiURL("sendMediaGroup")
		resp, err := s.postMultipart(url, key, func(writer *multipart.Writer) error {
			writer.WriteField("chat_id", fmt.Sprintf("%d", route.TelegramChatID))
			if route.TelegramTopicID > 0 {
				writer.WriteField("message_thread_id", fmt.Sprintf("%d", route.TelegramTopicID))
			}
			if caption != "" {
				writer.WriteField("caption", caption)
				writer.WriteField("parse_mode", "HTML")
			}
			if replyToMessageID != nil {
				writeReplyParameters(writer, *replyToMessageID)
			}

			media := []map[string]string{}
			for i, file := range files {
				media = append(media, map[string]string{
					"type":  s.getMediaType(file),
					"media": fmt.Sprintf("attach://file%d", i),
				})
			}

			if len(media) > 0 {
				media[0]["caption"] = caption
				media[0]["parse_mode"] = "HTML"
			}

			mediaJSON, _ := json.Marshal(media)
			writer.WriteField("media", string(mediaJSON))

			for i, file := range files {
				if err := writeMediaPart(writer, fmt.Sprintf("file%d", i), file); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)

		if resp.StatusCode == http.StatusTooManyRequests {
			if rateLimitErr, ok := isRateLimitError(string(body)); ok {
				s.log.Warnf("Rate limited by Telegram, waiting %d seconds", rateLimitErr.RetryAfter)
				s.sleep(time.Duration(rateLimitErr.RetryAfter) * time.Second)
				lastErr = rateLimitErr
				continue
			}
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		var result struct {
			OK     bool `json:"ok"`
			Result []struct {
				MessageID int `json:"message_id"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			lastErr = err
			continue
		}

		if !result.OK {
			lastErr = fmt.Errorf("telegram API returned not OK")
			continue
		}

		messageIDs := make([]int, len(result.Result))
		for i, r := range result.Result {
			messageIDs[i] = r.MessageID
		}

		s.log.Debugf("Media group sent in %v", time.Since(startTime))
		return messageIDs, nil
	}

	return nil, fmt.Errorf("failed to send media group after %d attempts: %w", s.maxRetries, lastErr)
}

func (s *TelegramSender) SendAudio(file *MediaFile, caption string, maxChatID int, replyToMessageID *int, key string) (int, error) {
	route := s.FindRoute(maxChatID)
	if route == nil {
		return 0, fmt.Errorf("no route found for MAX chat ID %d", maxChatID)
	}

	if caption != "" {
		processedCaption, shouldSend := s.checkLength(caption, true)
		if !shouldSend {
			return 0, fmt.Errorf("caption too long and truncation disabled")
		}
		caption = processedCaption
	}

	var lastErr error

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if attempt > 0 {
			retryDelay := s.baseRetryDelay * time.Duration(1<<uint(attempt-1))
			s.log.Warnf("Retrying SendAudio (attempt %d/%d) after %v: %v", attempt+1, s.maxRetries, retryDelay, lastErr)
			s.sleep(retryDelay)
		}

		startTime := time.Now()

		endpoint := "sendAudio"
		fieldName := "audio"

		url := s.apiURL(endpoint)
		resp, err := s.postMultipart(url, key, func(writer *multipart.Writer) error {
			writer.WriteField("chat_id", fmt.Sprintf("%d", route.TelegramChatID))
			if route.TelegramTopicID > 0 {
				writer.WriteField("message_thread_id", fmt.Sprintf("%d", route.TelegramTopicID))
			}
			if caption != "" {
				writer.WriteField("caption", caption)
				writer.WriteField("parse_mode", "HTML")
			}
			if replyToMessageID != nil {
				writeReplyParameters(writer, *replyToMessageID)
			}

			return writeMediaPart(writer, fieldName, file)
		})
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)

		if resp.StatusCode == http.StatusTooManyRequests {
			if rateLimitErr, ok := isRateLimitError(string(body)); ok {
				s.log.Warnf("Rate limited by Telegram, waiting %d seconds", rateLimitErr.RetryAfter)
				s.sleep(time.Duration(rateLimitErr.RetryAfter) * time.Second)
				lastErr = rateLimitErr
				continue
			}
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		var result struct {
			OK     bool `json:"ok"`
			Result struct {
				MessageID int `json:"message_id"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			lastErr = err
			continue
		}

		if !result.OK {
			lastErr = fmt.Errorf("telegram API returned not OK")
			continue
		}

		s.log.Debugf("Audio sent in %v", time.Since(startTime))
		return result.Result.MessageID, nil
	}

	return 0, fmt.Errorf("failed to send audio after %d retries: %w", s.maxRetries, lastErr)
}

func (s *TelegramSender) SendVoice(file *MediaFile, maxChatID int, replyToMessageID *int, duration int, key string) (int, error) {
	route := s.FindRoute(maxChatID)
	if route == nil {
		return 0, fmt.Errorf("no route found for MAX chat ID %d", maxChatID)
	}

	var lastErr error

	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if attempt > 0 {
			retryDelay := s.baseRetryDelay * time.Duration(1<<uint(attempt-1))
			s.log.Warnf("Retrying SendVoice (attempt %d/%d) after %v: %v", attempt+1, s.maxRetries, retryDelay, lastErr)
			s.sleep(retryDelay)
		}

		startTime := time.Now()

		url := s.apiURL("sendVoice")
		resp, err := s.postMultipart(url, key, func(writer *multipart.Writer) error {
			writer.WriteField("chat_id", fmt.Sprintf("%d", route.TelegramChatID))
			if route.TelegramTopicID > 0 {
				writer.WriteField("message_thread_id", fmt.Sprintf("%d", route.TelegramTopicID))
			}
			if replyToMessageID != nil {
				writeReplyParameters(writer, *replyToMessageID)
			}
			if duration > 0 {
				writer.WriteField("duration", fmt.Sprintf("%d", duration/1000))
			}

			return writeMediaPart(writer, "voice", file)
		})
		if err != nil {
			lastErr = err
			continue
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)

		if resp.StatusCode == http.StatusTooManyRequests {
			if rateLimitErr, ok := isRateLimitError(string(body)); ok {
				s.log.Warnf("Rate limited by Telegram, waiting %d seconds", rateLimitErr.RetryAfter)
				s.sleep(time.Duration(rateLimitErr.RetryAfter) * time.Second)
				lastErr = rateLimitErr
				continue
			}
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("telegram API error: %s", string(body))
			continue
		}

		var result struct {
			OK     bool `json:"ok"`
			Result struct {
				MessageID int `json:"message_id"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			lastErr = err
			continue
		}

		if !result.OK {
			lastErr = fmt.Errorf("telegram API returned not OK")
			continue
		}

		s.log.Debugf("Voice sent in %v", time.Since(startTime))
		return result.Result.MessageID, nil
	}

	return 0, fmt.Errorf("failed to send voice after %d retries: %w", s.maxRetries, lastErr)
}

func (s *TelegramSender) postMultipart(url, key string, build func(writer *multipart.Writer) error) (*http.Response, error) {
	reader, pipeWriter := io.Pipe()
	writer := multipart.NewWriter(pipeWriter)
	contentType := writer.FormDataContentType()

	go func() {
		err := build(writer)
		if err == nil {
			err = writer.Close()
		}
		pipeWriter.CloseWithError(err)
	}()

	req, err := http.NewRequest(http.MethodPost, url, reader)
	if err != nil {
		reader.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if key != "" {
		req.Header.Set(IdempotencyKeyHeader, key)
	}

	resp, err := s.uploadClient.Do(req)
	reader.Close()
	return resp, err
}

func replyParameters(messageID int) map[string]interface{} {
	return map[string]interface{}{
		"message_id":                  messageID,
		"allow_sending_without_reply": true,
	}
}

func writeReplyParameters(writer *multipart.Writer, messageID int) {
	data, _ := json.Marshal(replyParameters(messageID))
	writer.WriteField("reply_parameters", string(data))
}

func writeMediaPart(writer *multipart.Writer, fieldName string, file *MediaFile) error {
	part, err := writer.CreateFormFile(fieldName, file.Name)
	if err != nil {
		return err
	}

	reader, err := file.Open()
	if err != nil {
		return err
	}
	defer reader.Close()

	_, err = io.Copy(part, reader)
	return err
}

func (s *TelegramSender) getMediaType(file *MediaFile) string {
	ext := strings.ToLower(filepath.Ext(file.Name))
	switch ext {
	case ".jpg", ".jpeg", ".png", ".gif", ".webp":
		if file.Size > s.config.GetTelegramPhotoSizeLimit() {
			return "document"
		}
		return "photo"
	case ".mp4", ".avi", ".mov", ".mkv":
		return "video"
	default:
		return "document"
	}
}

func (s *TelegramSender) EditMessageText(chatID int64, messageID int, text string) error {
	processedText, shouldSend := s.checkLength(text, false)
	if !shouldSend {
		return fmt.Errorf("message too long and truncation disabled")
	}

	body, err := s.postJSON("editMessageText", map[string]interface{}{
		"chat_id":    chatID,
		"message_id": messageID,
		"text":       processedText,
		"parse_mode": "HTML",
	}, "")
	if err != nil {
		return err
	}

	var result struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}
	if !result.OK {
		return fmt.Errorf("telegram API returned not OK")
	}
	return nil
}

func (s *TelegramSender) EditMessageCaption(chatID int64, messageID int, caption string) error {
	if caption != "" {
		processedCaption, shouldSend := s.checkLength(caption, true)
		if !shouldSend {
			return fmt.Errorf("caption too long and truncation disabled")
		}
		caption = processedCaption
	}

	body, err := s.postJSON("editMessageCaption", map[string]interface{}{
		"chat_id":    chatID,
		"message_id": messageID,
		"caption":    caption,
		"parse_mode": "HTML",
	}, "")
	if err != nil {
		return err
	}

	var result struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}
	if !result.OK {
		return fmt.Errorf("telegram API returned not OK")
	}
	return nil
}

func (s *TelegramSender) DeleteMessage(chatID int64, messageID int) error {
	body, err := s.postJSON("deleteMessage", map[string]interface{}{
		"chat_id":    chatID,
		"message_id": messageID,
	}, "")
	if err != nil {
		return err
	}

	var result struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}
	if !result.OK {
		return fmt.Errorf("telegram API returned not OK")
	}
	return nil
}

func (s *TelegramSender) OpenFile(fileID string) (io.ReadCloser, int64, error) {
	jsonData, err := json.Marshal(map[string]interface{}{"file_id": fileID})
	if err != nil {
		return nil, 0, err
	}
	resp, err := s.httpClient.Post(s.apiURL("getFile"), "application/json", bytes.NewReader(jsonData))
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	var result struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
		Result      struct {
			FilePath string `json:"file_path"`
			FileSize int64  `json:"file_size"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, 0, fmt.Errorf("failed to parse Telegram response (HTTP %d): %w", resp.StatusCode, err)
	}
	if !result.OK {
		return nil, 0, fmt.Errorf("telegram API error: %s", result.Description)
	}

	if filepath.IsAbs(result.Result.FilePath) {
		file, err := os.Open(result.Result.FilePath)
		if err != nil {
			return nil, 0, err
		}
		return file, result.Result.FileSize, nil
	}

	fileURL := fmt.Sprintf("%s/file/bot%s/%s", s.config.TelegramAPIURL, s.botToken, result.Result.FilePath)
	fileResp, err := s.uploadClient.Get(fileURL)
	if err != nil {
		return nil, 0, err
	}
	if fileResp.StatusCode != http.StatusOK {
		fileResp.Body.Close()
		return nil, 0, fmt.Errorf("failed to download file from Telegram: HTTP %d", fileResp.StatusCode)
	}
	size := result.Result.FileSize
	if fileResp.ContentLength > 0 {
		size = fileResp.ContentLength
	}
	return fileResp.Body, size, nil
}

func (s *TelegramSender) SendDebugMessage(text string, userID int64) error {
	if userID == 0 || strings.TrimSpace(text) == "" {
		return nil
	}
	url := s.apiURL("sendMessage")

	payload := map[string]interface{}{
		"chat_id": userID,
		"text":    text,
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	resp, err := s.httpClient.Post(url, "application/json", bytes.NewReader(jsonData))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	var result struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("failed to parse Telegram response (HTTP %d): %w", resp.StatusCode, err)
	}
	if !result.OK {
		return fmt.Errorf("Telegram rejected debug message: %s", result.Description)
	}
	return nil
}
