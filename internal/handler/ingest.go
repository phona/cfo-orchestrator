package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/your-org/cfo-orchestrator/internal/aggregator"
	"github.com/your-org/cfo-orchestrator/internal/filter"
	"github.com/your-org/cfo-orchestrator/internal/media"
	"github.com/your-org/cfo-orchestrator/internal/mirror"
	"github.com/your-org/cfo-orchestrator/internal/model"
	"github.com/your-org/cfo-orchestrator/internal/storage"
)

// IngestHandler handles POST /v1/ingest/raw.
type IngestHandler struct {
	Store       *storage.Store
	Aggregator  *aggregator.Aggregator
	Mirror      *mirror.Mirror
	Transcriber media.Transcriber
}

// Handle processes an inbound multipart message.
func (h *IngestHandler) Handle(c *gin.Context) {
	reqID, _ := c.Get("request_id")

	metaRaw := c.PostForm("metadata")
	if metaRaw == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing metadata field"})
		return
	}

	var meta model.IngestMetadata
	if err := json.Unmarshal([]byte(metaRaw), &meta); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid metadata JSON"})
		return
	}

	// Short-circuit typing events.
	if filter.IsTypingEvent(meta) {
		c.JSON(http.StatusOK, gin.H{"status": "filtered", "event": meta.Event})
		return
	}

	// Save uploaded file (optional).
	var localPath string
	fh, err := c.FormFile("file")
	if err == nil {
		localPath, err = h.Store.Save(fh, meta.MsgType)
		if err != nil {
			slog.Error("failed to save file", "error", err, "request_id", reqID)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save file"})
			return
		}
		slog.Info("file saved", "path", localPath, "request_id", reqID)
	}

	textContent := c.PostForm("content")
	var transcript string

	// Convert silk to mp3 and transcribe at ingest time.
	if meta.MsgType == "voice" && localPath != "" && strings.HasSuffix(strings.ToLower(localPath), ".silk") {
		mp3Path, convErr := media.ConvertSilkToMp3(c.Request.Context(), localPath)
		if convErr != nil {
			slog.Error("silk conversion failed", "error", convErr, "path", localPath, "request_id", reqID)
		} else {
			localPath = mp3Path
		}
	}

	if meta.MsgType == "voice" && localPath != "" && h.Transcriber != nil {
		var txErr error
		transcript, txErr = h.Transcriber.Transcribe(c.Request.Context(), localPath)
		if txErr != nil {
			slog.Error("transcription failed", "error", txErr, "path", localPath, "request_id", reqID)
		} else if transcript != "" {
			textContent = transcript
		}
	}

	// Mirror to Chatwoot (skip if message already from Chatwoot).
	if meta.Origin != "chatwoot" && h.Mirror != nil {
		if err := h.Mirror.Forward(c.Request.Context(), meta, textContent, localPath, transcript); err != nil {
			slog.Error("mirror to chatwoot failed", "error", err, "request_id", reqID)
			// Non-fatal: continue processing.
		}
	}

	// Push to aggregator for debounced processing.
	h.Aggregator.Push(meta.SenderID, textContent, localPath, meta)

	c.JSON(http.StatusAccepted, gin.H{"status": "accepted"})
}
