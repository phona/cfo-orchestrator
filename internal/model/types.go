package model

// IngestMetadata is the JSON metadata attached to each inbound message.
type IngestMetadata struct {
	SenderID       string `json:"sender_id"`
	MsgType        string `json:"msg_type"`        // text, voice, image, video, file
	WorkflowAlias  string `json:"workflow_alias"`   // optional override for workflow selection
	Origin         string `json:"origin"`           // chatwoot, wechat, etc.
	ConversationID string `json:"conversation_id"`  // Chatwoot conversation ID (if from Chatwoot)
	Event          string `json:"event"`            // e.g. message_created, conversation_typing_on
}

// AggregatedMessage is the debounced bundle sent to the async pipeline.
type AggregatedMessage struct {
	SenderID   string
	Query      string   // concatenated text fragments
	LocalPaths []string // local file paths saved during ingestion
	Metadata   IngestMetadata
}
