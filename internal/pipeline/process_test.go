package pipeline_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/db"
	"github.com/your-org/cfo-orchestrator/internal/dify"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/pipeline"
	"github.com/your-org/cfo-orchestrator/internal/router"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

// stubChatResponse builds a Dify chat-messages JSON response.
func stubChatResponse(answer string) string {
	return fmt.Sprintf(`{
		"task_id": "task-1",
		"id": "msg-1",
		"message_id": "msg-1",
		"conversation_id": "conv-1",
		"mode": "blocking",
		"answer": %q,
		"created_at": 1700000000
	}`, answer)
}

// stubAnalyzeResponse builds a Dify workflows/run JSON response with an embedded result.
func stubAnalyzeResponse(persona string, meta map[string]interface{}, confidence float64) string {
	result := map[string]interface{}{
		"is_valid":        true,
		"persona_summary": persona,
		"meta_data":       meta,
		"confidence":      confidence,
		"error":           "",
	}
	resultJSON, _ := json.Marshal(result)

	return fmt.Sprintf(`{
		"workflow_run_id": "run-1",
		"task_id": "task-2",
		"data": {
			"id": "data-1",
			"workflow_id": "wf-1",
			"status": "succeeded",
			"outputs": {"result": %q},
			"error": "",
			"elapsed_time": 1.5
		}
	}`, string(resultJSON))
}

// stubChatwootMessages returns a JSON payload for the Chatwoot GET messages API.
func stubChatwootMessages(msgs ...egress.ChatwootMessage) string {
	payload, _ := json.Marshal(map[string]interface{}{"payload": msgs})
	return string(payload)
}

// setupDeps wires up all dependencies with WireMock and a real Postgres.
func setupDeps(t *testing.T) (
	wmClient *wiremock.Client,
	baseURL string,
	profileRepo *db.ProfileRepo,
	wfRouter *router.Router,
	difyClient *dify.Client,
	chatwootSender *egress.ChatwootSender,
) {
	t.Helper()

	wmClient, baseURL = testutil.StartWireMock(t)
	pool := testutil.StartPostgres(t)

	profileRepo = db.NewProfileRepo(pool)

	wfRouter, err := router.NewRouter(`{"reply":"reply-key","analyze":"analyze-key"}`)
	require.NoError(t, err)

	difyClient = dify.NewClient(baseURL)
	chatwootSender = egress.NewChatwootSender(baseURL, "cw-token", "1")

	return
}

func TestPipeline_TextMessage_ReplyAndAnalyze(t *testing.T) {
	wmClient, _, profileRepo, wfRouter, difyClient, chatwootSender := setupDeps(t)

	// Stub Chatwoot GET messages (incremental fetch for analyze)
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatwootMessages(
					egress.ChatwootMessage{ID: 10, Content: "Tell me about AI", MessageType: 0, CreatedAt: 1700000000},
				)),
		))

	// Stub Dify chat (reply)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WithHeader("Authorization", wiremock.EqualTo("Bearer reply-key")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatResponse("Hello! I'm your AI assistant.")),
		))

	// Stub Dify workflow (analyze)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WithHeader("Authorization", wiremock.EqualTo("Bearer analyze-key")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse(
					"User is a tech professional interested in AI",
					map[string]interface{}{"role": "engineer", "interest": "AI"},
					0.85,
				)),
		))

	// Stub Chatwoot egress
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	msg := model.AggregatedMessage{
		SenderID: "user-001",
		Query:    "Tell me about AI",
		Metadata: model.IngestMetadata{
			SenderID:       "user-001",
			MsgType:        "text",
			Origin:         "chatwoot",
			ConversationID: "conv-123",
			Event:          "message_created",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, nil)

	// Verify Dify chat was called
	chatReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/chat-messages"))
	matched, err := wmClient.Verify(chatReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected 1 call to Dify chat-messages")

	// Verify Dify analyze was called
	analyzeReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/workflows/run"))
	matched, err = wmClient.Verify(analyzeReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected 1 call to Dify workflows/run")

	// Verify Chatwoot egress received the reply
	cwReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages"))
	matched, err = wmClient.Verify(cwReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected 1 call to Chatwoot egress")

	// Verify database profile was updated by analyze with cursor advanced
	persona, meta, analyzedUpTo, dbErr := profileRepo.Get(ctx, "user-001")
	require.NoError(t, dbErr)
	assert.Contains(t, persona, "tech professional")
	assert.Equal(t, "engineer", meta["role"])
	assert.Equal(t, "AI", meta["interest"])
	assert.Equal(t, int64(10), analyzedUpTo)
}

func TestPipeline_DifyReplyFailure_NoEgress(t *testing.T) {
	wmClient, _, profileRepo, wfRouter, difyClient, chatwootSender := setupDeps(t)

	// Stub Chatwoot GET messages
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatwootMessages()),
		))

	// Stub Dify chat returns 500
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("internal error"),
		))

	// Stub Dify analyze succeeds (to verify independence)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse("New persona", nil, 0.5)),
		))

	// Stub Chatwoot (should NOT be called since reply failed)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	msg := model.AggregatedMessage{
		SenderID: "user-002",
		Query:    "Hello",
		Metadata: model.IngestMetadata{
			SenderID:       "user-002",
			MsgType:        "text",
			Origin:         "chatwoot",
			ConversationID: "conv-123",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, nil)

	// Chatwoot should NOT have been called (empty answer → early return)
	cwReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-123/messages"))
	matched, err := wmClient.Verify(cwReq, 0)
	require.NoError(t, err)
	assert.True(t, matched, "expected 0 calls to Chatwoot when Dify reply fails")
}

func TestPipeline_AnalyzeUpdatesProfile(t *testing.T) {
	wmClient, _, profileRepo, wfRouter, difyClient, chatwootSender := setupDeps(t)

	// Stub Chatwoot GET messages — return incremental messages
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-456/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatwootMessages(
					egress.ChatwootMessage{ID: 100, Content: "I need to automate our financial reports", MessageType: 0, CreatedAt: 1700000000},
					egress.ChatwootMessage{ID: 101, Content: "What tools do you recommend?", MessageType: 0, CreatedAt: 1700000010},
				)),
		))

	// Stub Dify chat
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatResponse("Sure, here's the info.")),
		))

	// Stub Dify analyze with high-confidence persona update
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse(
					"CFO at a mid-size company, interested in financial automation",
					map[string]interface{}{
						"title":   "CFO",
						"company": "Acme Corp",
						"focus":   "automation",
					},
					0.92,
				)),
		))

	// Stub Chatwoot egress
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-456/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	msg := model.AggregatedMessage{
		SenderID: "user-cfo",
		Query:    "I need to automate our financial reports",
		Metadata: model.IngestMetadata{
			SenderID:       "user-cfo",
			MsgType:        "text",
			Origin:         "chatwoot",
			ConversationID: "conv-456",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, nil)

	// Verify profile stored in database with cursor advanced to max message ID
	persona, meta, analyzedUpTo, err := profileRepo.Get(ctx, "user-cfo")
	require.NoError(t, err)
	assert.Contains(t, persona, "CFO")
	assert.Contains(t, persona, "financial automation")
	assert.Equal(t, "CFO", meta["title"])
	assert.Equal(t, "Acme Corp", meta["company"])
	assert.Equal(t, "automation", meta["focus"])
	assert.Equal(t, int64(101), analyzedUpTo)
}

func TestPipeline_WeChatPC_EgressRouting(t *testing.T) {
	wmClient, baseURL, profileRepo, wfRouter, difyClient, chatwootSender := setupDeps(t)

	// Create a WeChat sender pointing at WireMock
	wechatSender := egress.NewWechatSender(baseURL, "wx-token")

	// Stub Chatwoot GET messages
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/group-chat/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatwootMessages()),
		))

	// Stub Dify chat
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatResponse("WeChat reply here")),
		))

	// Stub Dify analyze (returns nothing important)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse("", nil, 0.1)),
		))

	// Stub WeChat egress
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/message/send")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"errcode":0,"errmsg":"ok"}`),
		))

	// Stub Chatwoot egress (always called)
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/group-chat/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	msg := model.AggregatedMessage{
		SenderID: "wx-user-001",
		Query:    "Hello from WeChat",
		Metadata: model.IngestMetadata{
			SenderID:       "wx-user-001",
			MsgType:        "text",
			Origin:         "wechat_pc",
			ConversationID: "group-chat",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, wechatSender)

	// Verify WeChat egress was called (origin = wechat_pc)
	wxReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/message/send"))
	matched, err := wmClient.Verify(wxReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected 1 call to WeChat egress for wechat_pc origin")

	// Verify Chatwoot also called (always sends to unified inbox)
	cwReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/group-chat/messages"))
	matched, err = wmClient.Verify(cwReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected 1 call to Chatwoot for unified inbox")
}

func TestPipeline_ChatwootFetchFails_FallsBackToCurrentBatch(t *testing.T) {
	wmClient, _, profileRepo, wfRouter, difyClient, chatwootSender := setupDeps(t)

	// Stub Chatwoot GET messages returns error — should fall back to msg.Query
	wmClient.StubFor(wiremock.Get(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-789/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("server error"),
		))

	// Stub Dify chat
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/chat-messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubChatResponse("Fallback reply")),
		))

	// Stub Dify analyze — should still be called with fallback query
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(stubAnalyzeResponse("Some persona", nil, 0.5)),
		))

	// Stub Chatwoot egress
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv-789/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	msg := model.AggregatedMessage{
		SenderID: "user-fallback",
		Query:    "Current batch query",
		Metadata: model.IngestMetadata{
			SenderID:       "user-fallback",
			MsgType:        "text",
			Origin:         "chatwoot",
			ConversationID: "conv-789",
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pipeline.ProcessAggregatedMessage(ctx, msg, wfRouter, difyClient, profileRepo, chatwootSender, nil)

	// Analyze should still have been called (with fallback query)
	analyzeReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/workflows/run"))
	matched, err := wmClient.Verify(analyzeReq, 1)
	require.NoError(t, err)
	assert.True(t, matched, "expected analyze to still run with fallback query")
}
