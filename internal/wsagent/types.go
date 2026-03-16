package wsagent

import "encoding/json"

// Envelope is the top-level WebSocket message format.
type Envelope struct {
	Type      string          `json:"type"`
	RequestID string          `json:"request_id,omitempty"`
	Data      json.RawMessage `json:"data"`
}

// RegisterData is sent by the agent on connect.
type RegisterData struct {
	AgentID string `json:"agent_id"`
}

// SendMessageData is sent downstream to tell the agent to send a WeChat message.
type SendMessageData struct {
	ToUser  string `json:"touser"`
	Content string `json:"content"`
}

// CommandData is sent downstream to execute a command on the agent.
type CommandData struct {
	Action string         `json:"action"`
	Params map[string]any `json:"params"`
}

// IngestMessageData is sent upstream by the agent with a new WeChat message.
type IngestMessageData struct {
	SenderID       string `json:"sender_id"`
	ConversationID string `json:"conversation_id"`
	MsgType        string `json:"msg_type"`
	Content        string `json:"content"`
	Origin         string `json:"origin"`
}
