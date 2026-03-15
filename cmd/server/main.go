package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/your-org/cfo-orchestrator/internal/aggregator"
	"github.com/your-org/cfo-orchestrator/internal/config"
	"github.com/your-org/cfo-orchestrator/internal/db"
	"github.com/your-org/cfo-orchestrator/internal/dify"
	"github.com/your-org/cfo-orchestrator/internal/egress"
	"github.com/your-org/cfo-orchestrator/internal/handler"
	"github.com/your-org/cfo-orchestrator/internal/media"
	"github.com/your-org/cfo-orchestrator/internal/mirror"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/router"
	"github.com/your-org/cfo-orchestrator/internal/storage"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Database
	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	profileRepo := db.NewProfileRepo(pool)

	// Workflow router
	wfRouter, err := router.NewRouter(cfg.WorkflowMap)
	if err != nil {
		slog.Error("failed to parse workflow map", "error", err)
		os.Exit(1)
	}

	// Dify client
	difyClient := dify.NewClient(cfg.DifyBaseURL)

	// Egress senders
	chatwootSender := egress.NewChatwootSender(cfg.ChatwootBaseURL, cfg.ChatwootToken, cfg.ChatwootAccountID)
	var wechatSender *egress.WechatSender
	if cfg.WechatBaseURL != "" {
		wechatSender = egress.NewWechatSender(cfg.WechatBaseURL, cfg.WechatToken)
	}

	// Transcriber (reuses reply app key for STT)
	sttKey, _ := wfRouter.SelectKey("reply", "")
	transcriber := media.NewDifyTranscriber(cfg.DifyBaseURL, sttKey)

	// Mirror
	mirrorSvc := mirror.NewMirror(chatwootSender)

	// Storage
	store := storage.NewStore(cfg.DataDir)

	// Aggregator with flush callback
	agg := aggregator.NewAggregator(cfg.DebounceWindow, func(msg model.AggregatedMessage) {
		flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		processAggregatedMessage(flushCtx, msg, wfRouter, difyClient, profileRepo, chatwootSender, wechatSender)
	})

	// Handler
	ingestHandler := &handler.IngestHandler{
		Store:       store,
		Aggregator:  agg,
		Mirror:      mirrorSvc,
		Transcriber: transcriber,
	}

	// Gin router
	r := gin.Default()
	r.Use(requestIDMiddleware())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.POST("/v1/ingest/raw", ingestHandler.Handle)

	srv := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: r,
	}

	go func() {
		slog.Info("starting server", "port", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("server forced to shutdown", "error", err)
	}

	slog.Info("server stopped")
}

// processAggregatedMessage handles the async pipeline after debounce fires.
// It runs two Dify calls in parallel:
//   - "reply" (chat app): generates a conversational reply
//   - "analyze" (workflow app): analyzes the message to update user profile
func processAggregatedMessage(
	ctx context.Context,
	msg model.AggregatedMessage,
	wfRouter *router.Router,
	difyClient *dify.Client,
	profileRepo *db.ProfileRepo,
	chatwootSender *egress.ChatwootSender,
	wechatSender *egress.WechatSender,
) {
	slog.Info("processing aggregated message",
		"sender_id", msg.SenderID,
		"origin", msg.Metadata.Origin,
		"files", len(msg.LocalPaths),
	)

	// Get existing persona for context.
	persona, metaMap, _ := profileRepo.Get(ctx, msg.SenderID)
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
			Type:           fileTypeFromPath(p),
			TransferMethod: "local_file",
			UploadFileID:   fileID,
		})
	}

	var (
		wg     sync.WaitGroup
		answer string
	)

	// --- Reply goroutine (chat app) ---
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

	// --- Analyze goroutine (workflow app) ---
	if analyzeErr == nil {
		wg.Add(1)
		go func() {
			defer wg.Done()

			wfReq := dify.WorkflowRunRequest{
				Inputs: map[string]interface{}{
					"query":               msg.Query,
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
				if err := profileRepo.Upsert(ctx, msg.SenderID, parsed.PersonaSummary, parsed.MetaData); err != nil {
					slog.Error("persona upsert failed", "error", err, "sender_id", msg.SenderID)
				} else {
					slog.Info("profile updated from analyze", "sender_id", msg.SenderID)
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
	case "wechat":
		if wechatSender != nil {
			if err := wechatSender.Send(ctx, msg.SenderID, answer); err != nil {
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

func fileTypeFromPath(p string) string {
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

func requestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader("X-Request-ID")
		if id == "" {
			id = uuid.New().String()
		}
		c.Set("request_id", id)
		c.Header("X-Request-ID", id)
		c.Next()
	}
}
