package mirror

import (
	"context"
	"log/slog"

	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/model"
)

// Mirror forwards inbound messages from any channel to Chatwoot as the unified inbox.
type Mirror struct {
	Chatwoot *egress.ChatwootSender
}

// NewMirror creates a Mirror.
func NewMirror(chatwoot *egress.ChatwootSender) *Mirror {
	return &Mirror{
		Chatwoot: chatwoot,
	}
}

// Forward mirrors an inbound message to Chatwoot.
// For voice messages, transcript should contain the transcribed text and localPath the mp3 file.
// For other file types, localPath is the file to attach.
func (m *Mirror) Forward(ctx context.Context, meta model.IngestMetadata, content, localPath, transcript string) error {
	convID := meta.ConversationID
	if convID == "" {
		convID = meta.SenderID // fallback: use sender_id as conversation identifier
	}

	// Voice messages: attach the mp3 file with transcript text.
	if meta.MsgType == "voice" && localPath != "" && transcript != "" {
		if err := m.Chatwoot.SendWithAttachment(ctx, convID, transcript, "incoming", []string{localPath}); err != nil {
			slog.Error("mirror: send voice with attachment failed", "error", err)
			return err
		}
		return nil
	}

	// File attachments (image/video/file): attach the file.
	if localPath != "" && content == "" {
		if err := m.Chatwoot.SendWithAttachment(ctx, convID, "", "incoming", []string{localPath}); err != nil {
			slog.Error("mirror: send file with attachment failed", "error", err)
			return err
		}
		return nil
	}

	// Text-only messages.
	if content != "" {
		return m.Chatwoot.Send(ctx, convID, content, "incoming")
	}

	return nil
}
