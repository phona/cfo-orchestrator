package pipeline_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/aggregator"
	"github.com/your-org/cfo-orchestrator/internal/db"
	"github.com/your-org/cfo-orchestrator/internal/dify"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/handler"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/pipeline"
	"github.com/your-org/cfo-orchestrator/internal/router"
	"github.com/your-org/cfo-orchestrator/internal/storage"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

// TestFullRoundTrip_IngestToReply tests the complete flow:
// HTTP POST /v1/ingest/raw → aggregator debounce → Dify (reply+analyze) → Chatwoot egress
func TestFullRoundTrip_IngestToReply(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// --- Infrastructure ---
	wmClient, baseURL := testutil.StartWireMock(t)
	pool := testutil.StartPostgres(t)
	profileRepo := db.NewProfileRepo(pool)

	wfRouter, err := router.NewRouter(`{"reply":"reply-key","analyze":"analyze-key"}`)
	require.NoError(t, err)

	difyClient := dify.NewClient(baseURL)
	chatwootSender := egress.NewChatwootSender(baseURL, "cw-token", "1")

	// --- WireMock stubs ---

	// Dify chat reply
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatResponse("Round-trip reply!")),
		))

	// Dify analyze
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse(
					"Test user persona",
					map[string]interface{}{"source": "roundtrip-test"},
					0.9,
				)),
		))

	// Chatwoot GET messages (incremental fetch for analyze)
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-rt/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatwootMessages(
					egress.ChatwootMessage{ID: 1, Content: "Hello from the round-trip test!", MessageType: 0, CreatedAt: 1700000000},
				)),
		))

	// Chatwoot egress
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-rt/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	// --- Wiring: aggregator → pipeline ---
	var wg sync.WaitGroup
	wg.Add(1)

	agg := aggregator.NewAggregator(200*time.Millisecond, func(msg model.AggregatedMessage) {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, nil)
	})

	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	ingestHandler := &handler.IngestHandler{
		Store:      store,
		Aggregator: agg,
	}

	// --- HTTP server ---
	r := gin.New()
	r.POST("/v1/ingest/raw", ingestHandler.Handle)

	// --- Send a text message ---
	meta := model.IngestMetadata{
		SenderID:       "rt-user",
		MsgType:        "text",
		Origin:         "chatwoot",
		ConversationID: "conv-rt",
		Event:          "message_created",
	}
	metaJSON, _ := json.Marshal(meta)

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	_ = writer.WriteField("metadata", string(metaJSON))
	_ = writer.WriteField("content", "Hello from the round-trip test!")
	writer.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	rec := httptest.NewRecorder()

	r.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusAccepted, rec.Code)

	// --- Wait for debounce flush + pipeline completion ---
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// OK
	case <-time.After(30 * time.Second):
		t.Fatal("timeout waiting for pipeline to complete")
	}

	// --- Verify: Dify chat was called ---
	chatReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/chat-messages"))
	matched, err := wmClient.Verify(chatReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected Dify chat-messages to be called once")

	// --- Verify: Dify analyze was called ---
	analyzeReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/workflows/run"))
	matched, err = wmClient.Verify(analyzeReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected Dify workflows/run to be called once")

	// --- Verify: Chatwoot received the reply ---
	cwReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-rt/messages"))
	matched, err = wmClient.Verify(cwReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected Chatwoot egress to be called once")

	// --- Verify: user profile updated in database ---
	ctx := context.Background()
	persona, meta2, _, dbErr := profileRepo.Get(ctx, "rt-user")
	require.NoError(t, dbErr)
	assert.Contains(t, persona, "Test user persona")
	assert.Equal(t, "roundtrip-test", meta2["source"])

	fmt.Println("Full round-trip test passed: ingest → debounce → Dify → Chatwoot egress → DB profile update")
}
