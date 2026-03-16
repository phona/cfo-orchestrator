package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
)

// ChatwootMessage represents a message returned by the Chatwoot messages API.
type ChatwootMessage struct {
	ID          int64  `json:"id"`
	Content     string `json:"content"`
	MessageType int    `json:"message_type"` // 0=incoming, 1=outgoing, 2=activity
	CreatedAt   int64  `json:"created_at"`
}

// ChatwootSender sends messages to Chatwoot conversations.
type ChatwootSender struct {
	BaseURL    string
	Token      string
	AccountID  string
	HTTPClient *http.Client
}

// NewChatwootSender creates a ChatwootSender.
func NewChatwootSender(baseURL, token, accountID string) *ChatwootSender {
	return &ChatwootSender{
		BaseURL:    baseURL,
		Token:      token,
		AccountID:  accountID,
		HTTPClient: http.DefaultClient,
	}
}

// Send posts a message to a Chatwoot conversation.
// messageType should be "incoming" (from customer) or "outgoing" (from agent/bot).
func (s *ChatwootSender) Send(ctx context.Context, conversationID, message, messageType string) error {
	payload := map[string]interface{}{
		"content":      message,
		"message_type": messageType,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("chatwoot send: marshal: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/accounts/%s/conversations/%s/messages", s.BaseURL, s.AccountID, conversationID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("chatwoot send: new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("api_access_token", s.Token)

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("chatwoot send: http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("chatwoot send: status %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

// SendWithAttachment posts a message with file attachments to a Chatwoot conversation
// using multipart/form-data.
// messageType should be "incoming" (from customer) or "outgoing" (from agent/bot).
func (s *ChatwootSender) SendWithAttachment(ctx context.Context, conversationID, message, messageType string, filePaths []string) error {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)

	if err := writer.WriteField("content", message); err != nil {
		return fmt.Errorf("chatwoot send attachment: write content: %w", err)
	}
	if err := writer.WriteField("message_type", messageType); err != nil {
		return fmt.Errorf("chatwoot send attachment: write message_type: %w", err)
	}

	for _, fp := range filePaths {
		f, err := os.Open(fp)
		if err != nil {
			return fmt.Errorf("chatwoot send attachment: open %s: %w", fp, err)
		}
		part, err := writer.CreateFormFile("attachments[]", filepath.Base(fp))
		if err != nil {
			f.Close()
			return fmt.Errorf("chatwoot send attachment: create form file: %w", err)
		}
		if _, err := io.Copy(part, f); err != nil {
			f.Close()
			return fmt.Errorf("chatwoot send attachment: copy file: %w", err)
		}
		f.Close()
	}

	if err := writer.Close(); err != nil {
		return fmt.Errorf("chatwoot send attachment: close writer: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/accounts/%s/conversations/%s/messages", s.BaseURL, s.AccountID, conversationID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return fmt.Errorf("chatwoot send attachment: new request: %w", err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("api_access_token", s.Token)

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("chatwoot send attachment: http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("chatwoot send attachment: status %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

// GetMessages fetches messages from a Chatwoot conversation after a given message ID.
// Returns up to 100 messages in ascending order.
func (s *ChatwootSender) GetMessages(ctx context.Context, conversationID string, afterID int64) ([]ChatwootMessage, error) {
	url := fmt.Sprintf("%s/api/v1/accounts/%s/conversations/%s/messages",
		s.BaseURL, s.AccountID, conversationID)
	if afterID > 0 {
		url += "?after=" + strconv.FormatInt(afterID, 10)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("chatwoot get messages: new request: %w", err)
	}
	req.Header.Set("api_access_token", s.Token)

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("chatwoot get messages: http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("chatwoot get messages: status %d: %s", resp.StatusCode, string(respBody))
	}

	var result struct {
		Payload []ChatwootMessage `json:"payload"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("chatwoot get messages: decode: %w", err)
	}

	return result.Payload, nil
}
