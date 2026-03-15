package egress_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestChatwootSend_Success(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv123/messages")).
		WithHeader("api_access_token", wiremock.EqualTo("cw-token")).
		WithHeader("Content-Type", wiremock.EqualTo("application/json")).
		WithBodyPattern(wiremock.Contains(`"content"`)).
		WithBodyPattern(wiremock.Contains(`"message_type":"outgoing"`)).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":1}`),
		))

	sender := egress.NewChatwootSender(baseURL, "cw-token", "1")
	err := sender.Send(context.Background(), "conv123", "Hello from bot", "outgoing")
	require.NoError(t, err)
}

func TestChatwootSend_ServerError(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv123/messages")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("server error"),
		))

	sender := egress.NewChatwootSender(baseURL, "cw-token", "1")
	err := sender.Send(context.Background(), "conv123", "Hello from bot", "outgoing")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}

func TestChatwootSendWithAttachment_Success(t *testing.T) {
	wmClient, baseURL := testutil.StartWireMock(t)

	wmClient.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv123/messages")).
		WithHeader("api_access_token", wiremock.EqualTo("cw-token")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithBody(`{"id":2}`),
		))

	// Create a temporary file to attach.
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "audio.mp3")
	require.NoError(t, os.WriteFile(tmpFile, []byte("fake-audio-data"), 0644))

	sender := egress.NewChatwootSender(baseURL, "cw-token", "1")
	err := sender.SendWithAttachment(context.Background(), "conv123", "voice transcript", "outgoing", []string{tmpFile})
	require.NoError(t, err)

	// Verify the multipart request was received.
	verifyReq := wiremock.NewRequest(http.MethodPost, wiremock.URLPathEqualTo("/api/v1/accounts/1/conversations/conv123/messages"))
	matched, verifyErr := wmClient.Verify(verifyReq, 1)
	require.NoError(t, verifyErr)
	assert.True(t, matched, "expected multipart POST to Chatwoot")
}
