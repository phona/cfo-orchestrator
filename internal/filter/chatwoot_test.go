package filter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/your-org/cfo-orchestrator/internal/filter"
	"github.com/your-org/cfo-orchestrator/internal/model"
)

func TestIsTypingEvent_On(t *testing.T) {
	meta := model.IngestMetadata{Event: "conversation_typing_on"}
	assert.True(t, filter.IsTypingEvent(meta))
}

func TestIsTypingEvent_Off(t *testing.T) {
	meta := model.IngestMetadata{Event: "conversation_typing_off"}
	assert.True(t, filter.IsTypingEvent(meta))
}

func TestIsTypingEvent_MessageCreated(t *testing.T) {
	meta := model.IngestMetadata{Event: "message_created"}
	assert.False(t, filter.IsTypingEvent(meta))
}

func TestIsTypingEvent_Empty(t *testing.T) {
	meta := model.IngestMetadata{Event: ""}
	assert.False(t, filter.IsTypingEvent(meta))
}
