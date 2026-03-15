package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/aggregator"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/handler"
	"github.com/your-org/cfo-orchestrator/internal/media"
	"github.com/your-org/cfo-orchestrator/internal/mirror"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/storage"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

// stubTranscriber implements media.Transcriber for testing.
type stubTranscriber struct {
	text string
	err  error
}

func (s *stubTranscriber) Transcribe(_ context.Context, _ string) (string, error) {
	return s.text, s.err
}

var _ media.Transcriber = (*stubTranscriber)(nil)

func setupRouter(t *testing.T) (*gin.Engine, *handler.IngestHandler, *sync.Mutex, *[]model.AggregatedMessage) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	var mu sync.Mutex
	var flushed []model.AggregatedMessage
	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		flushed = append(flushed, msg)
	})

	h := &handler.IngestHandler{
		Store:      store,
		Aggregator: agg,
	}

	r := gin.New()
	r.POST("/v1/ingest/raw", h.Handle)

	return r, h, &mu, &flushed
}

func TestIngest_TypingEvent(t *testing.T) {
	r, _, _, _ := setupRouter(t)

	meta := model.IngestMetadata{
		SenderID: "u1",
		Event:    "conversation_typing_on",
		Origin:   "chatwoot",
	}
	metaJSON, _ := json.Marshal(meta)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("metadata", string(metaJSON))
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "filtered")
}

func TestIngest_TextMessage(t *testing.T) {
	r, _, mu, flushed := setupRouter(t)

	meta := model.IngestMetadata{
		SenderID: "u1",
		MsgType:  "text",
		Origin:   "chatwoot",
		Event:    "message_created",
	}
	metaJSON, _ := json.Marshal(meta)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("metadata", string(metaJSON))
	w.WriteField("content", "hello world")
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Wait for aggregator flush.
	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, *flushed, 1)
	assert.Equal(t, "hello world", (*flushed)[0].Query)
}

func TestIngest_FileUpload(t *testing.T) {
	r, h, mu, flushed := setupRouter(t)
	_ = h

	meta := model.IngestMetadata{
		SenderID: "u1",
		MsgType:  "image",
		Origin:   "chatwoot",
		Event:    "message_created",
	}
	metaJSON, _ := json.Marshal(meta)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("metadata", string(metaJSON))
	part, err := w.CreateFormFile("file", "photo.jpg")
	require.NoError(t, err)
	_, err = part.Write([]byte("fake-image-data"))
	require.NoError(t, err)
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Wait for aggregator flush.
	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, *flushed, 1)
	require.Len(t, (*flushed)[0].LocalPaths, 1)

	// Verify file on disk.
	_, err = os.Stat((*flushed)[0].LocalPaths[0])
	assert.NoError(t, err)
}

func TestIngest_MissingMetadata(t *testing.T) {
	r, _, _, _ := setupRouter(t)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("content", "no metadata")
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "missing metadata")
}

func TestIngest_WithMirror(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathMatching("/api/v1/accounts/1/conversations/.*/messages")).
		WillReturnResponse(
			wiremock.NewResponse().WithStatus(http.StatusOK).WithBody(`{"id":1}`),
		))

	gin.SetMode(gin.TestMode)
	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	var mu sync.Mutex
	var flushed []model.AggregatedMessage
	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		flushed = append(flushed, msg)
	})

	chatwoot := egress.NewChatwootSender(baseURL, "token", "1")
	m := mirror.NewMirror(chatwoot)

	h := &handler.IngestHandler{
		Store:      store,
		Aggregator: agg,
		Mirror:     m,
	}

	router := gin.New()
	router.POST("/v1/ingest/raw", h.Handle)

	meta := model.IngestMetadata{
		SenderID:       "u1",
		MsgType:        "text",
		Origin:         "wechat",
		ConversationID: "conv1",
		Event:          "message_created",
	}
	metaJSON, _ := json.Marshal(meta)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("metadata", string(metaJSON))
	w.WriteField("content", "hi from wechat")
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Verify WireMock received the mirror request.
	verifyReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathMatching("/api/v1/accounts/1/conversations/.*/messages"))
	matched, verifyErr := wmClient.Verify(verifyReq, 1)
	// Allow time for the request to reach WireMock.
	if !matched && verifyErr == nil {
		time.Sleep(100 * time.Millisecond)
		matched, verifyErr = wmClient.Verify(verifyReq, 1)
	}
	assert.NoError(t, verifyErr)
	assert.True(t, matched, fmt.Sprintf("expected chatwoot mirror call"))
}

func TestIngest_VoiceMessage_TranscribedAndAggregated(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tmpDir := t.TempDir()
	store := storage.NewStore(tmpDir)

	var mu sync.Mutex
	var flushed []model.AggregatedMessage
	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		flushed = append(flushed, msg)
	})

	transcriber := &stubTranscriber{text: "hello from voice"}

	h := &handler.IngestHandler{
		Store:       store,
		Aggregator:  agg,
		Transcriber: transcriber,
	}

	r := gin.New()
	r.POST("/v1/ingest/raw", h.Handle)

	meta := model.IngestMetadata{
		SenderID: "u1",
		MsgType:  "voice",
		Origin:   "chatwoot",
		Event:    "message_created",
	}
	metaJSON, _ := json.Marshal(meta)

	// Create a fake audio file to upload (non-.silk so we skip ffmpeg conversion).
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	w.WriteField("metadata", string(metaJSON))
	part, err := w.CreateFormFile("file", "audio.mp3")
	require.NoError(t, err)
	_, err = part.Write([]byte("fake-audio"))
	require.NoError(t, err)
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/raw", &body)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Wait for aggregator flush.
	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, flushed, 1)
	assert.Equal(t, "hello from voice", flushed[0].Query, "aggregator should receive transcribed text")
}
