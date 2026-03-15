package media

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
)

// Transcriber converts an audio file to text.
type Transcriber interface {
	Transcribe(ctx context.Context, audioPath string) (string, error)
}

// DifyTranscriber calls Dify's /audio-to-text endpoint for speech-to-text.
type DifyTranscriber struct {
	BaseURL    string
	APIKey     string
	HTTPClient *http.Client
}

// NewDifyTranscriber creates a DifyTranscriber.
func NewDifyTranscriber(baseURL, apiKey string) *DifyTranscriber {
	return &DifyTranscriber{
		BaseURL:    baseURL,
		APIKey:     apiKey,
		HTTPClient: http.DefaultClient,
	}
}

type sttResponse struct {
	Text string `json:"text"`
}

// Transcribe sends the audio file to Dify STT and returns the transcript.
func (t *DifyTranscriber) Transcribe(ctx context.Context, audioPath string) (string, error) {
	f, err := os.Open(audioPath)
	if err != nil {
		return "", fmt.Errorf("transcribe: open file: %w", err)
	}
	defer f.Close()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)

	// Use correct MIME type so Dify accepts the audio file.
	filename := filepath.Base(audioPath)
	mimeType := mime.TypeByExtension(filepath.Ext(audioPath))
	if mimeType == "" {
		mimeType = "audio/mpeg"
	}
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename="%s"`, filename))
	h.Set("Content-Type", mimeType)
	part, err := writer.CreatePart(h)
	if err != nil {
		return "", fmt.Errorf("transcribe: create form file: %w", err)
	}
	if _, err := io.Copy(part, f); err != nil {
		return "", fmt.Errorf("transcribe: copy file: %w", err)
	}
	if err := writer.WriteField("user", "system"); err != nil {
		return "", fmt.Errorf("transcribe: write user field: %w", err)
	}
	writer.Close()

	url := t.BaseURL + "/audio-to-text"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return "", fmt.Errorf("transcribe: new request: %w", err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+t.APIKey)

	resp, err := t.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("transcribe: http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("transcribe: status %d: %s", resp.StatusCode, string(respBody))
	}

	var result sttResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("transcribe: decode response: %w", err)
	}

	return result.Text, nil
}
