package aggregator

import (
	"log/slog"
	"sync"
	"time"

	"github.com/your-org/cfo-orchestrator/internal/model"
)

// FlushFunc is called when a sender's debounce timer fires.
type FlushFunc func(msg model.AggregatedMessage)

// senderBuffer accumulates fragments for a single sender.
type senderBuffer struct {
	mu         sync.Mutex
	texts      []string
	localPaths []string
	metadata   model.IngestMetadata
	timer      *time.Timer
}

// Aggregator debounces messages per sender_id.
type Aggregator struct {
	buffers  sync.Map // map[string]*senderBuffer
	window   time.Duration
	flushFn  FlushFunc
}

// NewAggregator creates an Aggregator with the given debounce window and flush callback.
func NewAggregator(window time.Duration, flushFn FlushFunc) *Aggregator {
	return &Aggregator{
		window:  window,
		flushFn: flushFn,
	}
}

// Push appends content/path for a sender and resets the debounce timer.
func (a *Aggregator) Push(senderID, text, localPath string, meta model.IngestMetadata) {
	val, _ := a.buffers.LoadOrStore(senderID, &senderBuffer{})
	buf := val.(*senderBuffer)

	buf.mu.Lock()
	defer buf.mu.Unlock()

	if text != "" {
		buf.texts = append(buf.texts, text)
	}
	if localPath != "" {
		buf.localPaths = append(buf.localPaths, localPath)
	}
	buf.metadata = meta // keep latest metadata

	// Reset timer.
	if buf.timer != nil {
		buf.timer.Stop()
	}
	buf.timer = time.AfterFunc(a.window, func() {
		a.flush(senderID)
	})
}

func (a *Aggregator) flush(senderID string) {
	val, ok := a.buffers.LoadAndDelete(senderID)
	if !ok {
		return
	}
	buf := val.(*senderBuffer)

	buf.mu.Lock()
	msg := model.AggregatedMessage{
		SenderID:   senderID,
		Query:      joinTexts(buf.texts),
		LocalPaths: buf.localPaths,
		Metadata:   buf.metadata,
	}
	buf.mu.Unlock()

	slog.Info("debounce flush", "sender_id", senderID, "fragments", len(buf.texts), "files", len(buf.localPaths))
	a.flushFn(msg)
}

func joinTexts(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	result := parts[0]
	for _, p := range parts[1:] {
		result += "\n" + p
	}
	return result
}
