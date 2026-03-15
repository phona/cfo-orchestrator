package dify

// FileUploadResponse is the response from Dify's /files/upload endpoint.
type FileUploadResponse struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Size      int64  `json:"size"`
	Extension string `json:"extension"`
	MimeType  string `json:"mime_type"`
	CreatedAt int64  `json:"created_at"`
}

// FileInput references an uploaded file in a workflow run request.
type FileInput struct {
	Type           string `json:"type"`
	TransferMethod string `json:"transfer_method"`
	UploadFileID   string `json:"upload_file_id"`
}

// WorkflowRunRequest is the request body for Dify's /workflows/run endpoint.
type WorkflowRunRequest struct {
	Inputs       map[string]interface{} `json:"inputs"`
	ResponseMode string                 `json:"response_mode"`
	User         string                 `json:"user"`
	Files        []FileInput            `json:"files,omitempty"`
}

// WorkflowRunResponse is the response from Dify's /workflows/run endpoint.
type WorkflowRunResponse struct {
	WorkflowRunID string                 `json:"workflow_run_id"`
	TaskID        string                 `json:"task_id"`
	Data          WorkflowRunData        `json:"data"`
}

// WorkflowRunData holds the output data from a workflow run.
type WorkflowRunData struct {
	ID         string                 `json:"id"`
	WorkflowID string                `json:"workflow_id"`
	Status     string                `json:"status"`
	Outputs    map[string]interface{} `json:"outputs"`
	Error      string                `json:"error"`
	TotalTime  float64               `json:"elapsed_time"`
}

// ChatRequest is the request body for Dify's /chat-messages endpoint.
type ChatRequest struct {
	Inputs         map[string]interface{} `json:"inputs"`
	Query          string                 `json:"query"`
	ResponseMode   string                 `json:"response_mode"`
	User           string                 `json:"user"`
	ConversationID string                 `json:"conversation_id,omitempty"`
	Files          []FileInput            `json:"files,omitempty"`
}

// ChatResponse is the response from Dify's /chat-messages endpoint (blocking mode).
type ChatResponse struct {
	TaskID         string                 `json:"task_id"`
	ID             string                 `json:"id"`
	MessageID      string                 `json:"message_id"`
	ConversationID string                 `json:"conversation_id"`
	Mode           string                 `json:"mode"`
	Answer         string                 `json:"answer"`
	CreatedAt      int64                  `json:"created_at"`
	Metadata       map[string]interface{} `json:"metadata,omitempty"`
}
