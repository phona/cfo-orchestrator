package filter

import "github.com/your-org/cfo-orchestrator/internal/model"

// IsTypingEvent returns true if the metadata indicates a Chatwoot typing indicator event.
func IsTypingEvent(meta model.IngestMetadata) bool {
	return meta.Event == "conversation_typing_on" || meta.Event == "conversation_typing_off"
}
