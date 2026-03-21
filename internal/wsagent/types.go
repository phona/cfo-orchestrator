package wsagent

import (
	"encoding/json"
	"time"
)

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

// HeartbeatData is sent upstream by the agent periodically.
type HeartbeatData struct {
	AgentID        string  `json:"agent_id"`
	Timestamp      float64 `json:"timestamp"`
	State          string  `json:"state"`           // active, break, inactive, rate_limited, sending, idle, error, stopped
	QueueSize      int     `json:"queue_size"`
	HourlySent     int     `json:"hourly_sent"`
	DailySent      int     `json:"daily_sent"`
	LastSendTS     float64 `json:"last_send_ts"`
	Uptime         float64 `json:"uptime"`
	Error          string  `json:"error"`
	DeferredCount  int     `json:"deferred_count"`
	LifecycleState string  `json:"lifecycle_state,omitempty"`
}

// AgentStatus is the server-side health view of a connected agent.
type AgentStatus struct {
	AgentID         string    `json:"agent_id"`
	Connected       bool      `json:"connected"`
	RegisteredAt    time.Time `json:"registered_at"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
	LastActivityAt  time.Time `json:"last_activity_at"`
	Health          string    `json:"health"` // healthy, warning, stuck, offline
	LastHeartbeat   *HeartbeatData `json:"last_heartbeat,omitempty"`
}
