package mirror_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/mirror"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestMirror_TextMessage(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv1/messages")).
		WithBodyPattern(wiremock.Contains(`hello`)).
		WillReturnResponse(
			wiremock.NewResponse().WithStatus(http.StatusOK).WithBody(`{"id":1}`),
		))

	chatwoot := egress.NewChatwootSender(baseURL, "token", "1")
	m := mirror.NewMirror(chatwoot)

	meta := model.IngestMetadata{
		SenderID:       "u1",
		MsgType:        "text",
		Origin:         "wechat",
		ConversationID: "conv1",
	}
	err := m.Forward(context.Background(), meta, "hello", "", "")
	require.NoError(t, err)
}

func TestMirror_VoiceMessage_Transcribed(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	// SendWithAttachment uses multipart, so we match on URL path only.
	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv1/messages")).
		WillReturnResponse(
			wiremock.NewResponse().WithStatus(http.StatusOK).WithBody(`{"id":1}`),
		))

	// Create a temporary mp3 file for the attachment.
	tmpDir := t.TempDir()
	mp3Path := filepath.Join(tmpDir, "audio.mp3")
	require.NoError(t, os.WriteFile(mp3Path, []byte("fake-mp3-data"), 0644))

	chatwoot := egress.NewChatwootSender(baseURL, "token", "1")
	m := mirror.NewMirror(chatwoot)

	meta := model.IngestMetadata{
		SenderID:       "u1",
		MsgType:        "voice",
		Origin:         "wechat",
		ConversationID: "conv1",
	}
	err := m.Forward(context.Background(), meta, "", mp3Path, "hi")
	require.NoError(t, err)

	// Verify the request was made (multipart with attachment).
	verifyReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv1/messages"))
	matched, verifyErr := wmClient.Verify(verifyReq, 1)
	require.NoError(t, verifyErr)
	require.True(t, matched, "expected SendWithAttachment call for voice message")
}

func TestMirror_FileMessage(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv1/messages")).
		WillReturnResponse(
			wiremock.NewResponse().WithStatus(http.StatusOK).WithBody(`{"id":1}`),
		))

	// Create a temporary image file for the attachment.
	tmpDir := t.TempDir()
	imgPath := filepath.Join(tmpDir, "photo.jpg")
	require.NoError(t, os.WriteFile(imgPath, []byte("fake-image-data"), 0644))

	chatwoot := egress.NewChatwootSender(baseURL, "token", "1")
	m := mirror.NewMirror(chatwoot)

	meta := model.IngestMetadata{
		SenderID:       "u1",
		MsgType:        "image",
		Origin:         "wechat",
		ConversationID: "conv1",
	}
	err := m.Forward(context.Background(), meta, "", imgPath, "")
	require.NoError(t, err)

	verifyReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv1/messages"))
	matched, verifyErr := wmClient.Verify(verifyReq, 1)
	require.NoError(t, verifyErr)
	require.True(t, matched, "expected SendWithAttachment call for file message")
}
