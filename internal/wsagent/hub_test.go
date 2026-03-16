package wsagent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testUpgrader is a websocket upgrader for test servers.
var testUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// startTestServer creates an httptest.Server that upgrades to websocket and
// registers the connection with the given hub under agentID.
// It returns the server and a cleanup function.
func startTestServer(t *testing.T, hub *Hub, agentID string) (*httptest.Server, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade failed: %v", err)
			return
		}
		hub.Register(agentID, conn)
		// Block until the connection is closed so the server stays alive.
		hub.ReadPump(agentID, conn)
	}))
	return srv, func() { srv.Close() }
}

// dialWS dials the test server and returns a websocket client connection.
func dialWS(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	require.NoError(t, err)
	return conn
}

func TestRegisterAndSend(t *testing.T) {
	hub := NewHub()
	agentID := "agent-1"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	// Wait for registration to propagate.
	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Send a message through the hub.
	payload := Envelope{Type: "send_message", Data: json.RawMessage(`{"touser":"u1","content":"hello"}`)}
	data, err := json.Marshal(payload)
	require.NoError(t, err)

	err = hub.Send(agentID, data)
	require.NoError(t, err)

	// Read the message on the client side.
	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg, err := clientConn.ReadMessage()
	require.NoError(t, err)

	var received Envelope
	err = json.Unmarshal(msg, &received)
	require.NoError(t, err)
	assert.Equal(t, "send_message", received.Type)
}

func TestSendToDisconnected(t *testing.T) {
	hub := NewHub()

	err := hub.Send("nonexistent-agent", []byte(`{"type":"ping"}`))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not connected")
}

func TestSendToAny(t *testing.T) {
	hub := NewHub()
	agentID := "agent-any-1"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	// Wait for registration.
	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// SendToAny should deliver to the only connected agent.
	payload := `{"type":"test","data":null}`
	err := hub.SendToAny([]byte(payload))
	require.NoError(t, err)

	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg, err := clientConn.ReadMessage()
	require.NoError(t, err)
	assert.JSONEq(t, payload, string(msg))
}

func TestSendToAnyNoAgent(t *testing.T) {
	hub := NewHub()

	err := hub.SendToAny([]byte(`{"type":"ping"}`))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no agent connected")
}

func TestUnregister(t *testing.T) {
	hub := NewHub()
	agentID := "agent-unreg"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	// Wait for registration.
	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	assert.Equal(t, 1, hub.ConnectedCount())

	// Unregister the agent.
	hub.Unregister(agentID)

	assert.False(t, hub.IsConnected(agentID))
	assert.Equal(t, 0, hub.ConnectedCount())

	// Sending should now fail.
	err := hub.Send(agentID, []byte(`{"type":"ping"}`))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not connected")
}
