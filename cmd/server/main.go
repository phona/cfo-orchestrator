package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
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
	"github.com/your-org/cfo-orchestrator/internal/pipeline"
	"github.com/your-org/cfo-orchestrator/internal/router"
	"github.com/your-org/cfo-orchestrator/internal/storage"
	"github.com/your-org/cfo-orchestrator/internal/wsagent"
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

	// WebSocket agent hub for WeChat egress
	agentHub := wsagent.NewHub()
	var wechatSender egress.WechatEgress = egress.NewWechatWSSender(agentHub)

	// Transcriber (reuses reply app key for STT)
	sttKey, _ := wfRouter.SelectKey("reply", "")
	transcriber := media.NewDifyTranscriber(cfg.DifyBaseURL, sttKey)

	// Mirror
	mirrorSvc := mirror.NewMirror(chatwootSender)

	// Storage
	store := storage.NewStore(cfg.DataDir)

	// Wire agent hub to push upstream messages into the aggregator.
	// (Set up after aggregator is created below.)

	// Aggregator with flush callback
	agg := aggregator.NewAggregator(cfg.DebounceWindow, func(msg model.AggregatedMessage) {
		flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		pipeline.ProcessAggregatedMessage(flushCtx, msg, wfRouter, difyClient, profileRepo, chatwootSender, wechatSender)
	})

	// Handler
	ingestHandler := &handler.IngestHandler{
		Store:       store,
		Aggregator:  agg,
		Mirror:      mirrorSvc,
		Transcriber: transcriber,
	}

	// Wire agent hub: upstream messages from WebSocket go into the aggregator.
	agentHub.OnMessage = func(agentID string, env wsagent.Envelope) {
		if env.Type == "message" {
			var data wsagent.IngestMessageData
			if err := json.Unmarshal(env.Data, &data); err != nil {
				slog.Error("ws ingest parse error", "error", err, "agent_id", agentID)
				return
			}
			meta := model.IngestMetadata{
				SenderID:       data.SenderID,
				MsgType:        data.MsgType,
				Origin:         data.Origin,
				ConversationID: data.ConversationID,
				Event:          "message_created",
			}
			agg.Push(data.SenderID, data.Content, "", meta)
			slog.Info("ws message ingested", "sender_id", data.SenderID, "agent_id", agentID)
		}
	}

	// Gin router
	r := gin.Default()
	r.Use(requestIDMiddleware())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.POST("/v1/ingest/raw", ingestHandler.Handle)
	r.GET("/ws/agent", agentHub.HandleWebSocket(cfg.WechatToken))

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
