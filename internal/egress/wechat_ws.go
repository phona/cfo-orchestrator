package egress

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/your-org/cfo-orchestrator/internal/wsagent"
)

// WechatWSSender sends messages to WeChat via the WebSocket agent hub.
// Implements WechatEgress.
type WechatWSSender struct {
	Hub *wsagent.Hub
}

// NewWechatWSSender creates a WechatWSSender that sends via the hub.
func NewWechatWSSender(hub *wsagent.Hub) *WechatWSSender {
	return &WechatWSSender{Hub: hub}
}

// Send pushes a message to a connected agent via WebSocket.
func (s *WechatWSSender) Send(ctx context.Context, userID, message string) error {
	data, err := json.Marshal(wsagent.SendMessageData{
		ToUser:  userID,
		Content: message,
	})
	if err != nil {
		return fmt.Errorf("wechat ws: marshal data: %w", err)
	}

	env, err := json.Marshal(wsagent.Envelope{
		Type: "send_message",
		Data: data,
	})
	if err != nil {
		return fmt.Errorf("wechat ws: marshal envelope: %w", err)
	}

	if err := s.Hub.SendToAny(env); err != nil {
		return fmt.Errorf("wechat ws: %w", err)
	}

	return nil
}
