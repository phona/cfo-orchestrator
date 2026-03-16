package wsagent

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// HandleWebSocket returns a Gin handler that upgrades to WebSocket.
// The agent must send a "register" message first, then communication proceeds.
func (h *Hub) HandleWebSocket(expectedToken string) gin.HandlerFunc {
	return func(c *gin.Context) {
		token := c.Query("token")
		if token != expectedToken {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
			return
		}

		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			slog.Error("ws upgrade failed", "error", err)
			return
		}

		// Read the first message — must be a register message.
		_, message, err := conn.ReadMessage()
		if err != nil {
			slog.Error("ws read register failed", "error", err)
			conn.Close()
			return
		}

		var env Envelope
		if err := json.Unmarshal(message, &env); err != nil || env.Type != "register" {
			slog.Error("ws expected register message", "got", env.Type, "error", err)
			conn.Close()
			return
		}

		var reg RegisterData
		if err := json.Unmarshal(env.Data, &reg); err != nil || reg.AgentID == "" {
			slog.Error("ws invalid register data", "error", err)
			conn.Close()
			return
		}

		h.Register(reg.AgentID, conn)

		// ReadPump blocks until disconnect, then calls Unregister.
		h.ReadPump(reg.AgentID, conn)
	}
}
