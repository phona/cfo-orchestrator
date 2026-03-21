package wsagent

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

func TestRegisterReplacesOldConnection(t *testing.T) {
	hub := NewHub()
	agentID := "agent-replace"

	// Create two servers that only Register (no ReadPump) so we control lifecycle.
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		hub.Register(agentID, conn)
		// Block until connection closes to keep the server alive.
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv1.Close()

	clientConn1 := dialWS(t, srv1)
	defer clientConn1.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	assert.Equal(t, 1, hub.ConnectedCount())

	// Register again with the same agentID via a second server.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		hub.Register(agentID, conn)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv2.Close()

	clientConn2 := dialWS(t, srv2)
	defer clientConn2.Close()

	// Wait for re-registration.
	time.Sleep(100 * time.Millisecond)

	// Should still have exactly 1 connection for this agentID.
	assert.Equal(t, 1, hub.ConnectedCount())

	// Old connection should be closed: reading from it should fail.
	clientConn1.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err := clientConn1.ReadMessage()
	assert.Error(t, err, "old connection should be closed after replacement")

	// New connection should work fine.
	payload := `{"type":"ping","data":null}`
	err = hub.Send(agentID, []byte(payload))
	require.NoError(t, err)

	clientConn2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, msg, err := clientConn2.ReadMessage()
	require.NoError(t, err)
	assert.JSONEq(t, payload, string(msg))
}

func TestSendBufferFull(t *testing.T) {
	hub := NewHub()
	agentID := "agent-full"

	// Manually inject an AgentConn so writePump doesn't drain the channel.
	ac := &AgentConn{
		sendCh:  make(chan []byte, sendBufferSize),
		agentID: agentID,
	}
	hub.mu.Lock()
	hub.conns[agentID] = ac
	hub.mu.Unlock()

	// Fill the send buffer completely.
	for i := 0; i < sendBufferSize; i++ {
		err := hub.Send(agentID, []byte(`{"type":"flood"}`))
		require.NoError(t, err, "send #%d should succeed", i)
	}

	// Next send should fail with buffer full.
	err := hub.Send(agentID, []byte(`{"type":"overflow"}`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "buffer full")
}

func TestReadPumpOnMessage(t *testing.T) {
	hub := NewHub()
	agentID := "agent-onmsg"

	received := make(chan Envelope, 1)
	receivedAgent := make(chan string, 1)
	hub.OnMessage = func(id string, env Envelope) {
		receivedAgent <- id
		received <- env
	}

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Client sends a JSON envelope to the server.
	env := Envelope{Type: "test_event", Data: json.RawMessage(`{"key":"value"}`)}
	err := clientConn.WriteJSON(env)
	require.NoError(t, err)

	// Verify OnMessage was called with correct values.
	select {
	case gotAgent := <-receivedAgent:
		assert.Equal(t, agentID, gotAgent)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnMessage agentID")
	}

	select {
	case gotEnv := <-received:
		assert.Equal(t, "test_event", gotEnv.Type)
		assert.JSONEq(t, `{"key":"value"}`, string(gotEnv.Data))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnMessage envelope")
	}
}

func TestReadPumpInvalidJSON(t *testing.T) {
	hub := NewHub()
	agentID := "agent-badjson"

	received := make(chan Envelope, 1)
	hub.OnMessage = func(id string, env Envelope) {
		received <- env
	}

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Send invalid JSON — ReadPump should log and continue, not crash.
	err := clientConn.WriteMessage(websocket.TextMessage, []byte(`not json at all`))
	require.NoError(t, err)

	// Send valid JSON afterward.
	env := Envelope{Type: "after_bad", Data: json.RawMessage(`{}`)}
	err = clientConn.WriteJSON(env)
	require.NoError(t, err)

	// OnMessage should only fire for the valid message.
	select {
	case gotEnv := <-received:
		assert.Equal(t, "after_bad", gotEnv.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnMessage after invalid JSON")
	}

	// Agent should still be connected.
	assert.True(t, hub.IsConnected(agentID))
}

func TestReadPumpClientDisconnect(t *testing.T) {
	hub := NewHub()
	agentID := "agent-disconnect"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Close the client connection with a normal closure.
	clientConn.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"),
	)
	clientConn.Close()

	// ReadPump should detect the close and call Unregister.
	require.Eventually(t, func() bool {
		return !hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	assert.Equal(t, 0, hub.ConnectedCount())
}

func TestSendToAnySkipsFullBuffer(t *testing.T) {
	hub := NewHub()

	// Create two agents manually. Fill agent-1's buffer so SendToAny must skip it.
	ac1 := &AgentConn{
		sendCh:  make(chan []byte, sendBufferSize),
		agentID: "agent-skip-1",
	}
	for i := 0; i < sendBufferSize; i++ {
		ac1.sendCh <- []byte(`{"type":"filler"}`)
	}

	ac2 := &AgentConn{
		sendCh:  make(chan []byte, sendBufferSize),
		agentID: "agent-skip-2",
	}

	hub.mu.Lock()
	hub.conns["agent-skip-1"] = ac1
	hub.conns["agent-skip-2"] = ac2
	hub.mu.Unlock()

	// SendToAny should skip agent-skip-1 (full) and deliver to agent-skip-2.
	err := hub.SendToAny([]byte(`{"type":"routed"}`))
	require.NoError(t, err)

	// agent-skip-2 should have received the message.
	select {
	case msg := <-ac2.sendCh:
		assert.JSONEq(t, `{"type":"routed"}`, string(msg))
	default:
		t.Fatal("expected message in agent-skip-2 sendCh")
	}
}

func TestWritePumpWriteError(t *testing.T) {
	hub := NewHub()
	agentID := "agent-writeerr"

	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		// Block to keep server alive.
		select {}
	}))
	defer srv.Close()

	clientConn := dialWS(t, srv)

	serverConn := <-serverConnCh

	// Register starts writePump in background.
	hub.Register(agentID, serverConn)
	require.True(t, hub.IsConnected(agentID))

	// Close the underlying TCP connection on the client side so the
	// server-side write will get an error.
	clientConn.UnderlyingConn().Close()
	time.Sleep(50 * time.Millisecond)

	// Queue several messages so writePump has something to write on a broken conn.
	for i := 0; i < 5; i++ {
		_ = hub.Send(agentID, []byte(`{"type":"will_fail"}`))
	}

	// Give writePump time to process and hit the write error.
	time.Sleep(200 * time.Millisecond)
}

// ---- Heartbeat & Health Tests ----

func TestRecordHeartbeat(t *testing.T) {
	hub := NewHub()
	agentID := "agent-hb"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Record a heartbeat
	hb := &HeartbeatData{
		State:      "active",
		QueueSize:  3,
		HourlySent: 45,
		DailySent:  180,
		Uptime:     3600.0,
		Error:      "",
	}
	hub.RecordHeartbeat(agentID, hb)

	// Verify health was updated
	hub.mu.RLock()
	ah := hub.health[agentID]
	hub.mu.RUnlock()

	assert.NotNil(t, ah)
	assert.Equal(t, "active", ah.lastHeartbeat.State)
	assert.Equal(t, 3, ah.lastHeartbeat.QueueSize)
	assert.WithinDuration(t, time.Now(), ah.lastHeartbeatAt, 2*time.Second)
}

func TestAgentStatusesHealthy(t *testing.T) {
	hub := NewHub()
	agentID := "agent-healthy"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Record a recent heartbeat
	hub.RecordHeartbeat(agentID, &HeartbeatData{State: "active"})

	statuses := hub.AgentStatuses()
	require.Len(t, statuses, 1)
	assert.Equal(t, agentID, statuses[0].AgentID)
	assert.True(t, statuses[0].Connected)
	assert.Equal(t, "healthy", statuses[0].Health)
}

func TestAgentStatusesStuck(t *testing.T) {
	hub := NewHub()
	agentID := "agent-stuck"

	// Manually inject health with old heartbeat
	hub.mu.Lock()
	hub.conns[agentID] = &AgentConn{agentID: agentID, sendCh: make(chan []byte, 1)}
	hub.health[agentID] = &agentHealth{
		registeredAt:    time.Now().Add(-10 * time.Minute),
		lastHeartbeatAt: time.Now().Add(-2 * time.Minute), // 2 min ago > 90s threshold
		lastActivityAt:  time.Now().Add(-2 * time.Minute),
	}
	hub.mu.Unlock()

	statuses := hub.AgentStatuses()
	require.Len(t, statuses, 1)
	assert.Equal(t, "stuck", statuses[0].Health)
}

func TestAgentStatusesWarning(t *testing.T) {
	hub := NewHub()
	agentID := "agent-warn"

	hub.mu.Lock()
	hub.conns[agentID] = &AgentConn{agentID: agentID, sendCh: make(chan []byte, 1)}
	hub.health[agentID] = &agentHealth{
		registeredAt:    time.Now().Add(-10 * time.Minute),
		lastHeartbeatAt: time.Now().Add(-70 * time.Second), // 70s > 60s warning, < 90s stuck
		lastActivityAt:  time.Now(),
	}
	hub.mu.Unlock()

	statuses := hub.AgentStatuses()
	require.Len(t, statuses, 1)
	assert.Equal(t, "warning", statuses[0].Health)
}

func TestAgentStatusesOffline(t *testing.T) {
	hub := NewHub()
	agentID := "agent-offline"

	// Health entry exists but no connection
	hub.mu.Lock()
	hub.health[agentID] = &agentHealth{
		registeredAt:    time.Now().Add(-10 * time.Minute),
		lastHeartbeatAt: time.Now(),
		lastActivityAt:  time.Now(),
	}
	hub.mu.Unlock()

	statuses := hub.AgentStatuses()
	require.Len(t, statuses, 1)
	assert.Equal(t, "offline", statuses[0].Health)
	assert.False(t, statuses[0].Connected)
}

func TestAgentStatusesWarningOnError(t *testing.T) {
	hub := NewHub()
	agentID := "agent-err"

	hub.mu.Lock()
	hub.conns[agentID] = &AgentConn{agentID: agentID, sendCh: make(chan []byte, 1)}
	hub.health[agentID] = &agentHealth{
		registeredAt:    time.Now(),
		lastHeartbeatAt: time.Now(),
		lastActivityAt:  time.Now(),
		lastHeartbeat:   &HeartbeatData{State: "error", Error: "send failed"},
	}
	hub.mu.Unlock()

	statuses := hub.AgentStatuses()
	require.Len(t, statuses, 1)
	assert.Equal(t, "warning", statuses[0].Health)
}

func TestDetectStuckCallsOnStuck(t *testing.T) {
	hub := NewHub()
	agentID := "agent-detect"

	// Inject a stuck agent
	hub.mu.Lock()
	hub.conns[agentID] = &AgentConn{agentID: agentID, sendCh: make(chan []byte, 1)}
	hub.health[agentID] = &agentHealth{
		registeredAt:    time.Now().Add(-10 * time.Minute),
		lastHeartbeatAt: time.Now().Add(-5 * time.Minute), // way past threshold
		lastActivityAt:  time.Now().Add(-5 * time.Minute),
	}
	hub.mu.Unlock()

	stuckCh := make(chan string, 1)
	hub.OnStuck = func(id string, status AgentStatus) {
		stuckCh <- id
	}

	ctx, cancel := context.WithCancel(context.Background())
	go hub.DetectStuck(ctx)

	select {
	case got := <-stuckCh:
		assert.Equal(t, agentID, got)
	case <-time.After(heartbeatTimeout + 5*time.Second):
		t.Fatal("timed out waiting for stuck detection")
	}
	cancel()
}

func TestUnregisterCleansUpHealth(t *testing.T) {
	hub := NewHub()
	agentID := "agent-cleanup"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Verify health entry exists
	hub.mu.RLock()
	_, hasHealth := hub.health[agentID]
	hub.mu.RUnlock()
	assert.True(t, hasHealth)

	// Unregister should clean up health
	hub.Unregister(agentID)

	hub.mu.RLock()
	_, hasHealth = hub.health[agentID]
	hub.mu.RUnlock()
	assert.False(t, hasHealth)
}

func TestWritePumpChannelClose(t *testing.T) {
	hub := NewHub()
	agentID := "agent-chclose"

	srv, cleanup := startTestServer(t, hub, agentID)
	defer cleanup()

	clientConn := dialWS(t, srv)
	defer clientConn.Close()

	require.Eventually(t, func() bool {
		return hub.IsConnected(agentID)
	}, 2*time.Second, 10*time.Millisecond)

	// Unregister closes sendCh, which triggers the !ok branch in writePump
	// (sends CloseMessage and returns).
	hub.Unregister(agentID)

	// The client should receive a close message.
	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := clientConn.ReadMessage()
	assert.Error(t, err, "client should get close or error after channel close")
}
