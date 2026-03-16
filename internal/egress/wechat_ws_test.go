package egress

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/your-org/cfo-orchestrator/internal/wsagent"
)

var testUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// startAgentServer creates a test server that registers a websocket connection
// with the hub under the given agentID.
func startAgentServer(t *testing.T, hub *wsagent.Hub, agentID string) (*httptest.Server, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade failed: %v", err)
			return
		}
		hub.Register(agentID, conn)
		hub.ReadPump(agentID, conn)
	}))
	return srv, func() { srv.Close() }
}

func TestWechatWSSender_Send(t *testing.T) {
	hub := wsagent.NewHub()
	agentID := "wechat-agent-1"

	srv, cleanup := startAgentServer(t, hub, agentID)
	defer cleanup()

	// Dial the test server as a client (simulating the agent side).
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(url, nil)
	require.NoError(t, err)
	defer clientConn.Close()

	// Wait for registration.
	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	sender := NewWechatWSSender(hub)

	// Send a message through the sender.
	err = sender.Send(context.Background(), "user-123", "Hello from test")
	require.NoError(t, err)

	// Read the message on the agent (client) side and verify the envelope.
	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg, err := clientConn.ReadMessage()
	require.NoError(t, err)

	var env wsagent.Envelope
	err = json.Unmarshal(msg, &env)
	require.NoError(t, err)
	assert.Equal(t, "send_message", env.Type)

	var data wsagent.SendMessageData
	err = json.Unmarshal(env.Data, &data)
	require.NoError(t, err)
	assert.Equal(t, "user-123", data.ToUser)
	assert.Equal(t, "Hello from test", data.Content)
}

func TestWechatWSSender_NoAgent(t *testing.T) {
	hub := wsagent.NewHub()
	sender := NewWechatWSSender(hub)

	err := sender.Send(context.Background(), "user-123", "Hello")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no agent connected")
}
