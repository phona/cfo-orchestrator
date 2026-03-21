package main

import (
	"context"
	"encoding/json"
	"fmt"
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
		switch env.Type {
		case "message":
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

		case "heartbeat":
			var hb wsagent.HeartbeatData
			if err := json.Unmarshal(env.Data, &hb); err != nil {
				slog.Error("ws heartbeat parse error", "error", err, "agent_id", agentID)
				return
			}
			agentHub.RecordHeartbeat(agentID, &hb)
			slog.Debug("heartbeat received", "agent_id", agentID, "state", hb.State)
		}
	}

	// Stuck detection background goroutine — alert to Chatwoot + log
	agentHub.OnStuck = func(agentID string, status wsagent.AgentStatus) {
		slog.Error("ALERT: agent appears stuck, may need human intervention",
			"agent_id", agentID,
			"last_heartbeat", status.LastHeartbeatAt,
			"last_activity", status.LastActivityAt,
		)
		if cfg.AlertConversationID != "" {
			alertMsg := fmt.Sprintf(
				"⚠️ Agent %s 疑似卡死\n状态: %s\n最后心跳: %s\n最后活跃: %s",
				agentID,
				status.Health,
				status.LastHeartbeatAt.Format("15:04:05"),
				status.LastActivityAt.Format("15:04:05"),
			)
			if status.LastHeartbeat != nil {
				alertMsg += fmt.Sprintf(
					"\n队列积压: %d\n错误: %s",
					status.LastHeartbeat.QueueSize,
					status.LastHeartbeat.Error,
				)
			}
			alertCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := chatwootSender.Send(alertCtx, cfg.AlertConversationID, alertMsg, "outgoing"); err != nil {
				slog.Error("failed to send stuck alert to Chatwoot", "error", err)
			}
		}
	}
	go agentHub.DetectStuck(ctx)

	// Gin router
	r := gin.Default()
	r.Use(requestIDMiddleware())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.GET("/healthz/agents", func(c *gin.Context) {
		statuses := agentHub.AgentStatuses()
		overall := "ok"
		for _, s := range statuses {
			if s.Health == "stuck" {
				overall = "stuck"
				break
			}
			if s.Health == "warning" || s.Health == "offline" {
				overall = "degraded"
			}
		}
		c.JSON(http.StatusOK, gin.H{
			"status":          overall,
			"connected_count": agentHub.ConnectedCount(),
			"agents":          statuses,
		})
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
