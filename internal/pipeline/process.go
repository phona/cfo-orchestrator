package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"

	"github.com/your-org/cfo-orchestrator/internal/db"
	"github.com/your-org/cfo-orchestrator/internal/dify"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/router"
)

// ProcessAggregatedMessage handles the async pipeline after debounce fires.
// It runs two Dify calls in parallel:
//   - "reply" (chat app): generates a conversational reply using the current batch
//   - "analyze" (workflow app): fetches incremental messages from Chatwoot and updates user profile
func ProcessAggregatedMessage(
	ctx context.Context,
	msg model.AggregatedMessage,
	wfRouter *router.Router,
	difyClient *dify.Client,
	profileRepo *db.ProfileRepo,
	chatwootSender *egress.ChatwootSender,
	wechatSender egress.WechatEgress,
) {
	slog.Info("processing aggregated message",
		"sender_id", msg.SenderID,
		"origin", msg.Metadata.Origin,
		"files", len(msg.LocalPaths),
	)

	// Get existing persona for context.
	persona, metaMap, analyzedUpTo, _ := profileRepo.Get(ctx, msg.SenderID)
	var structuredMeta string
	if len(metaMap) > 0 {
		if b, err := json.Marshal(metaMap); err == nil {
			structuredMeta = string(b)
		}
	}

	// Resolve API keys for both apps.
	replyKey, replyErr := wfRouter.SelectKey("reply", msg.Metadata.MsgType)
	analyzeKey, analyzeErr := wfRouter.SelectKey("analyze", msg.Metadata.MsgType)

	if replyErr != nil && analyzeErr != nil {
		slog.Error("no API keys found for reply or analyze", "sender_id", msg.SenderID)
		return
	}

	// Upload files to Dify (use reply key; files are already mp3 from ingest).
	uploadKey := replyKey
	if uploadKey == "" {
		uploadKey = analyzeKey
	}
	var fileInputs []dify.FileInput
	for _, p := range msg.LocalPaths {
		fileID, err := difyClient.UploadFile(ctx, uploadKey, p)
		if err != nil {
			slog.Error("dify upload failed", "error", err, "path", p)
			continue
		}
		fileInputs = append(fileInputs, dify.FileInput{
			Type:           FileTypeFromPath(p),
			TransferMethod: "local_file",
			UploadFileID:   fileID,
		})
	}

	var (
		wg     sync.WaitGroup
		answer string
	)

	// --- Reply goroutine (chat app) — uses current batch only ---
	if replyErr == nil {
		wg.Add(1)
		go func() {
			defer wg.Done()

			chatReq := dify.ChatRequest{
				Inputs: map[string]interface{}{
					"persona_context":     persona,
					"structured_metadata": structuredMeta,
				},
				Query:        msg.Query,
				ResponseMode: "blocking",
				User:         msg.SenderID,
				Files:        fileInputs,
			}
			chatResp, err := difyClient.RunChat(ctx, replyKey, chatReq)
			if err != nil {
				slog.Error("dify chat (reply) failed", "error", err, "sender_id", msg.SenderID)
				return
			}
			answer = chatResp.Answer
			slog.Info("dify chat reply received", "sender_id", msg.SenderID, "answer_len", len(answer))
		}()
	}

	// --- Analyze goroutine (workflow app) — fetches incremental messages from Chatwoot ---
	if analyzeErr == nil {
		wg.Add(1)
		go func() {
			defer wg.Done()

			// Fetch unanalyzed messages from Chatwoot.
			convID := msg.Metadata.ConversationID
			if convID == "" {
				convID = msg.SenderID
			}

			analyzeQuery, newCursor := buildAnalyzeQuery(ctx, chatwootSender, convID, analyzedUpTo, msg.Query)

			wfReq := dify.WorkflowRunRequest{
				Inputs: map[string]interface{}{
					"query":               analyzeQuery,
					"persona_context":     persona,
					"structured_metadata": structuredMeta,
				},
				ResponseMode: "blocking",
				User:         msg.SenderID,
				Files:        fileInputs,
			}
			wfResp, err := difyClient.RunWorkflow(ctx, analyzeKey, wfReq)
			if err != nil {
				slog.Error("dify workflow (analyze) failed", "error", err, "sender_id", msg.SenderID)
				return
			}

			if wfResp.Data.Status != "succeeded" {
				slog.Error("dify workflow (analyze) did not succeed",
					"status", wfResp.Data.Status,
					"error", wfResp.Data.Error,
					"sender_id", msg.SenderID,
				)
				return
			}

			resultRaw, _ := wfResp.Data.Outputs["result"].(string)
			if resultRaw == "" {
				slog.Warn("analyze returned empty result", "sender_id", msg.SenderID)
				return
			}

			var parsed struct {
				IsValid        bool                   `json:"is_valid"`
				PersonaSummary string                 `json:"persona_summary"`
				MetaData       map[string]interface{} `json:"meta_data"`
				Confidence     float64                `json:"confidence"`
				Error          string                 `json:"error"`
			}
			if err := json.Unmarshal([]byte(resultRaw), &parsed); err != nil {
				slog.Error("failed to parse analyze result", "error", err, "sender_id", msg.SenderID)
				return
			}

			if !parsed.IsValid {
				slog.Warn("analyze result invalid", "error", parsed.Error, "sender_id", msg.SenderID)
				return
			}

			slog.Info("analyze result parsed",
				"sender_id", msg.SenderID,
				"confidence", parsed.Confidence,
				"meta_fields", len(parsed.MetaData),
			)

			if parsed.PersonaSummary != "" || len(parsed.MetaData) > 0 {
				if err := profileRepo.Upsert(ctx, msg.SenderID, parsed.PersonaSummary, parsed.MetaData, newCursor); err != nil {
					slog.Error("persona upsert failed", "error", err, "sender_id", msg.SenderID)
				} else {
					slog.Info("profile updated from analyze",
						"sender_id", msg.SenderID,
						"analyzed_up_to", newCursor,
					)
				}
			}
		}()
	}

	wg.Wait()

	// Send reply from chat app.
	if answer == "" {
		slog.Warn("empty answer from chat app", "sender_id", msg.SenderID)
		return
	}

	// Send reply to origin.
	switch msg.Metadata.Origin {
	case "wechat", "wechat_pc":
		if wechatSender != nil {
			target := msg.Metadata.ConversationID
			if target == "" {
				target = msg.SenderID
			}
			if err := wechatSender.Send(ctx, target, answer); err != nil {
				slog.Error("wechat egress failed", "error", err, "sender_id", msg.SenderID)
			}
		}
	case "chatwoot":
		// Reply already goes via Chatwoot below.
	default:
		slog.Warn("unknown origin, skipping origin egress", "origin", msg.Metadata.Origin)
	}

	// Always send reply to Chatwoot (unified inbox).
	convID := msg.Metadata.ConversationID
	if convID == "" {
		convID = msg.SenderID
	}
	if err := chatwootSender.Send(ctx, convID, answer, "outgoing"); err != nil {
		slog.Error("chatwoot egress failed", "error", err, "sender_id", msg.SenderID)
	}
}

// buildAnalyzeQuery fetches incremental messages from Chatwoot and builds
// the query string for the analyze workflow. Falls back to the current batch
// if Chatwoot is unreachable or returns no new messages.
// Returns the query string and the new cursor (max message ID).
func buildAnalyzeQuery(
	ctx context.Context,
	chatwootSender *egress.ChatwootSender,
	conversationID string,
	analyzedUpTo int64,
	fallbackQuery string,
) (query string, newCursor int64) {
	msgs, err := chatwootSender.GetMessages(ctx, conversationID, analyzedUpTo)
	if err != nil {
		slog.Warn("failed to fetch Chatwoot messages for analysis, using current batch",
			"error", err,
			"conversation_id", conversationID,
		)
		return fallbackQuery, analyzedUpTo
	}

	if len(msgs) == 0 {
		return fallbackQuery, analyzedUpTo
	}

	// Build query from incremental messages (incoming only, skip bot/agent messages).
	var parts []string
	var maxID int64
	for _, m := range msgs {
		if m.ID > maxID {
			maxID = m.ID
		}
		if m.MessageType == 0 && m.Content != "" { // 0 = incoming
			parts = append(parts, m.Content)
		}
	}

	if len(parts) == 0 {
		return fallbackQuery, maxID
	}

	slog.Info("built incremental analyze query",
		"conversation_id", conversationID,
		"messages_fetched", len(msgs),
		"incoming_messages", len(parts),
		"cursor_from", analyzedUpTo,
		"cursor_to", maxID,
	)

	return fmt.Sprintf("[Conversation history]\n%s", strings.Join(parts, "\n")), maxID
}

// FileTypeFromPath determines the Dify file type from a file extension.
func FileTypeFromPath(p string) string {
	ext := strings.ToLower(filepath.Ext(p))
	switch ext {
	case ".mp3", ".wav", ".ogg", ".silk":
		return "audio"
	case ".jpg", ".jpeg", ".png", ".gif", ".webp":
		return "image"
	case ".mp4", ".avi", ".mov":
		return "video"
	default:
		return "document"
	}
}
