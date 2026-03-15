package dify_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wiremock "github.com/wiremock/go-wiremock"
	"github.com/your-org/cfo-orchestrator/internal/dify"
	"github.com/your-org/cfo-orchestrator/internal/testutil"
)

func TestUploadFile_Success(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/files/upload")).
		WithHeader("Authorization", wiremock.EqualTo("Bearer test-key")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusCreated).
				WithHeader("Content-Type", "application/json").
				WithBody(`{"id":"file-123","name":"test.txt","size":5,"extension":"txt","mime_type":"text/plain","created_at":1234567890}`),
		))

	// Create a temp file to upload.
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "test.txt")
	require.NoError(t, os.WriteFile(tmpFile, []byte("hello"), 0o644))

	c := dify.NewClient(baseURL)
	fileID, err := c.UploadFile(context.Background(), "test-key", tmpFile)
	require.NoError(t, err)
	assert.Equal(t, "file-123", fileID)
}

func TestUploadFile_ServerError(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/files/upload")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusInternalServerError).
				WithBody("internal error"),
		))

	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "test.txt")
	require.NoError(t, os.WriteFile(tmpFile, []byte("hello"), 0o644))

	c := dify.NewClient(baseURL)
	_, err := c.UploadFile(context.Background(), "test-key", tmpFile)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}

func TestRunWorkflow_Success(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	respJSON := `{
		"workflow_run_id": "run-1",
		"task_id": "task-1",
		"data": {
			"id": "data-1",
			"workflow_id": "wf-1",
			"status": "succeeded",
			"outputs": {"reply": "Hello from Dify"},
			"error": "",
			"elapsed_time": 1.5
		}
	}`

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WithHeader("Authorization", wiremock.EqualTo("Bearer wf-key")).
		WithHeader("Content-Type", wiremock.EqualTo("application/json")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusOK).
				WithHeader("Content-Type", "application/json").
				WithBody(respJSON),
		))

	c := dify.NewClient(baseURL)
	resp, err := c.RunWorkflow(context.Background(), "wf-key", dify.WorkflowRunRequest{
		Inputs:       map[string]interface{}{"query": "hi"},
		ResponseMode: "blocking",
		User:         "u1",
	})
	require.NoError(t, err)
	assert.Equal(t, "run-1", resp.WorkflowRunID)
	assert.Equal(t, "succeeded", resp.Data.Status)
	assert.Equal(t, "Hello from Dify", resp.Data.Outputs["reply"])
}

func TestRunWorkflow_Error(t *testing.T) {
	client, baseURL := testutil.StartWireMock(t)

	client.StubFor(wiremock.Post(wiremock.URLPathEqualTo("/workflows/run")).
		WillReturnResponse(
			wiremock.NewResponse().
				WithStatus(http.StatusBadRequest).
				WithBody(`{"error":"bad request"}`),
		))

	c := dify.NewClient(baseURL)
	_, err := c.RunWorkflow(context.Background(), "wf-key", dify.WorkflowRunRequest{
		Inputs:       map[string]interface{}{"query": "hi"},
		ResponseMode: "blocking",
		User:         "u1",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 400")
}
