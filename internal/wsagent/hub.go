package wsagent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = 30 * time.Second
	sendBufferSize = 256

	// Health thresholds
	heartbeatTimeout = 90 * time.Second  // no heartbeat → stuck
	warningTimeout   = 60 * time.Second  // no heartbeat → warning
)

// AgentConn represents a connected WebSocket agent.
type AgentConn struct {
	conn    *websocket.Conn
	sendCh  chan []byte
	agentID string
}

// agentHealth tracks server-side health state for an agent.
type agentHealth struct {
	registeredAt    time.Time
	lastHeartbeatAt time.Time
	lastActivityAt  time.Time
	lastHeartbeat   *HeartbeatData
}

// Hub manages connected WebSocket agents.
type Hub struct {
	mu     sync.RWMutex
	conns  map[string]*AgentConn
	health map[string]*agentHealth

	// OnMessage is called when an agent sends an upstream message.
	OnMessage func(agentID string, env Envelope)

	// OnStuck is called when an agent is detected as stuck. Optional.
	OnStuck func(agentID string, status AgentStatus)
}

// NewHub creates a new Hub.
func NewHub() *Hub {
	return &Hub{
		conns:  make(map[string]*AgentConn),
		health: make(map[string]*agentHealth),
	}
}

// Register adds a new agent connection and starts its write pump.
func (h *Hub) Register(agentID string, conn *websocket.Conn) {
	ac := &AgentConn{
		conn:    conn,
		sendCh:  make(chan []byte, sendBufferSize),
		agentID: agentID,
	}

	now := time.Now()
	h.mu.Lock()
	// Close existing connection for the same agent ID.
	if old, ok := h.conns[agentID]; ok {
		close(old.sendCh)
		old.conn.Close()
	}
	h.conns[agentID] = ac
	h.health[agentID] = &agentHealth{
		registeredAt:    now,
		lastHeartbeatAt: now,
		lastActivityAt:  now,
	}
	h.mu.Unlock()

	slog.Info("agent registered", "agent_id", agentID)

	go h.writePump(ac)
}

// Unregister removes an agent connection.
func (h *Hub) Unregister(agentID string) {
	h.mu.Lock()
	if ac, ok := h.conns[agentID]; ok {
		close(ac.sendCh)
		ac.conn.Close()
		delete(h.conns, agentID)
	}
	delete(h.health, agentID)
	h.mu.Unlock()

	slog.Info("agent unregistered", "agent_id", agentID)
}

// RecordHeartbeat updates health tracking for an agent.
func (h *Hub) RecordHeartbeat(agentID string, hb *HeartbeatData) {
	now := time.Now()
	h.mu.Lock()
	if ah, ok := h.health[agentID]; ok {
		ah.lastHeartbeatAt = now
		ah.lastHeartbeat = hb
		if hb.State == "sending" || hb.State == "active" {
			ah.lastActivityAt = now
		}
	}
	h.mu.Unlock()
}

// AgentStatuses returns health status for all known agents.
func (h *Hub) AgentStatuses() []AgentStatus {
	h.mu.RLock()
	defer h.mu.RUnlock()

	now := time.Now()
	statuses := make([]AgentStatus, 0, len(h.health))
	for agentID, ah := range h.health {
		_, connected := h.conns[agentID]
		health := "healthy"
		if !connected {
			health = "offline"
		} else {
			sinceBeat := now.Sub(ah.lastHeartbeatAt)
			if sinceBeat > heartbeatTimeout {
				health = "stuck"
			} else if sinceBeat > warningTimeout {
				health = "warning"
			} else if ah.lastHeartbeat != nil && ah.lastHeartbeat.Error != "" {
				health = "warning"
			}
		}
		statuses = append(statuses, AgentStatus{
			AgentID:         agentID,
			Connected:       connected,
			RegisteredAt:    ah.registeredAt,
			LastHeartbeatAt: ah.lastHeartbeatAt,
			LastActivityAt:  ah.lastActivityAt,
			Health:          health,
			LastHeartbeat:   ah.lastHeartbeat,
		})
	}
	return statuses
}

// DetectStuck runs periodically to detect unresponsive agents.
// Call this in a background goroutine: go hub.DetectStuck(ctx)
func (h *Hub) DetectStuck(ctx context.Context) {
	ticker := time.NewTicker(heartbeatTimeout / 2)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			statuses := h.AgentStatuses()
			for _, s := range statuses {
				if s.Health == "stuck" {
					slog.Warn("agent stuck detected",
						"agent_id", s.AgentID,
						"last_heartbeat", s.LastHeartbeatAt,
						"since", time.Since(s.LastHeartbeatAt).Round(time.Second),
					)
					if h.OnStuck != nil {
						h.OnStuck(s.AgentID, s)
					}
				}
			}
		}
	}
}

// Send sends a message to a specific agent. Returns error if not connected.
func (h *Hub) Send(agentID string, msg []byte) error {
	h.mu.RLock()
	ac, ok := h.conns[agentID]
	h.mu.RUnlock()

	if !ok {
		return fmt.Errorf("agent %q not connected", agentID)
	}

	select {
	case ac.sendCh <- msg:
		return nil
	default:
		return fmt.Errorf("agent %q send buffer full", agentID)
	}
}

// SendToAny sends a message to the first available agent.
func (h *Hub) SendToAny(msg []byte) error {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for _, ac := range h.conns {
		select {
		case ac.sendCh <- msg:
			return nil
		default:
			continue
		}
	}
	return fmt.Errorf("no agent connected")
}

// IsConnected checks if an agent is connected.
func (h *Hub) IsConnected(agentID string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, ok := h.conns[agentID]
	return ok
}

// ConnectedCount returns the number of connected agents.
func (h *Hub) ConnectedCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.conns)
}

// writePump sends messages from sendCh to the WebSocket connection.
func (h *Hub) writePump(ac *AgentConn) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-ac.sendCh:
			if !ok {
				// Channel closed, connection being removed.
				ac.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			ac.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := ac.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				slog.Error("ws write error", "agent_id", ac.agentID, "error", err)
				return
			}
		case <-ticker.C:
			ac.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := ac.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// ReadPump reads messages from a WebSocket connection and dispatches them.
// This should be called in the handler goroutine (blocks until disconnect).
func (h *Hub) ReadPump(agentID string, conn *websocket.Conn) {
	defer h.Unregister(agentID)

	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				slog.Error("ws read error", "agent_id", agentID, "error", err)
			}
			return
		}

		var env Envelope
		if err := json.Unmarshal(message, &env); err != nil {
			slog.Error("ws parse error", "agent_id", agentID, "error", err)
			continue
		}

		if h.OnMessage != nil {
			h.OnMessage(agentID, env)
		}
	}
}
