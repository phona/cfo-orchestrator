package media_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/media"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestTranscribe_Success(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/audio-to-text")).
		WithHeader("Authorization", wiremock.EqualTo("Bearer stt-key")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(`{"text":"hello world"}`),
		))

	// Create a temp audio file.
	tmpDir := t.TempDir()
	audioFile := filepath.Join(tmpDir, "audio.mp3")
	require.NoError(t, os.WriteFile(audioFile, []byte("fake-audio-data"), 0o644))

	transcriber := media.NewDifyTranscriber(baseURL, "stt-key")
	text, err := transcriber.Transcribe(context.Background(), audioFile)
	require.NoError(t, err)
	assert.Equal(t, "hello world", text)
}

func TestTranscribe_ServerError(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/audio-to-text")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("stt error"),
		))

	tmpDir := t.TempDir()
	audioFile := filepath.Join(tmpDir, "audio.mp3")
	require.NoError(t, os.WriteFile(audioFile, []byte("fake-audio-data"), 0o644))

	transcriber := media.NewDifyTranscriber(baseURL, "stt-key")
	_, err := transcriber.Transcribe(context.Background(), audioFile)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}
