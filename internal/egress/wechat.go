package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// WechatEgress is the interface for sending messages to WeChat.
type WechatEgress interface {
	Send(ctx context.Context, userID, message string) error
}

// WechatSender sends messages to WeChat users via HTTP (legacy).
// Implements WechatEgress.
type WechatSender struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// NewWechatSender creates a WechatSender.
func NewWechatSender(baseURL, token string) *WechatSender {
	return &WechatSender{
		BaseURL:    baseURL,
		Token:      token,
		HTTPClient: http.DefaultClient,
	}
}

// Send posts a text message to a WeChat user.
func (s *WechatSender) Send(ctx context.Context, userID, message string) error {
	payload := map[string]interface{}{
		"touser":  userID,
		"msgtype": "text",
		"text": map[string]string{
			"content": message,
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("wechat send: marshal: %w", err)
	}

	url := fmt.Sprintf("%s/message/send?access_token=%s", s.BaseURL, s.Token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("wechat send: new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("wechat send: http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("wechat send: status %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}
