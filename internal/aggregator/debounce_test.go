package aggregator_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/your-org/cfo-orchestrator/internal/aggregator"
	"github.com/your-org/cfo-orchestrator/internal/model"
)

func TestAggregator_SingleMessage(t *testing.T) {
	var mu sync.Mutex
	var got *model.AggregatedMessage

	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		got = &msg
	})

	meta := model.IngestMetadata{SenderID: "u1", MsgType: "text"}
	agg.Push("u1", "hello", "", meta)

	// Wait for flush.
	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.NotNil(t, got, "expected flush to fire")
	assert.Equal(t, "u1", got.SenderID)
	assert.Equal(t, "hello", got.Query)
	assert.Empty(t, got.LocalPaths)
}

func TestAggregator_MultipleMessages_SameSender(t *testing.T) {
	var mu sync.Mutex
	var got *model.AggregatedMessage

	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		got = &msg
	})

	meta := model.IngestMetadata{SenderID: "u1", MsgType: "text"}
	agg.Push("u1", "line1", "", meta)
	agg.Push("u1", "line2", "/tmp/a.jpg", meta)
	agg.Push("u1", "line3", "/tmp/b.jpg", meta)

	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.NotNil(t, got)
	assert.Equal(t, "line1\nline2\nline3", got.Query)
	assert.Equal(t, []string{"/tmp/a.jpg", "/tmp/b.jpg"}, got.LocalPaths)
}

func TestAggregator_DifferentSenders(t *testing.T) {
	var mu sync.Mutex
	results := make(map[string]*model.AggregatedMessage)

	agg := aggregator.NewAggregator(100*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		results[msg.SenderID] = &msg
	})

	agg.Push("u1", "hello", "", model.IngestMetadata{SenderID: "u1"})
	agg.Push("u2", "world", "", model.IngestMetadata{SenderID: "u2"})

	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, results, 2)
	assert.Equal(t, "hello", results["u1"].Query)
	assert.Equal(t, "world", results["u2"].Query)
}

func TestAggregator_TimerReset(t *testing.T) {
	var mu sync.Mutex
	flushCount := 0
	var got *model.AggregatedMessage

	agg := aggregator.NewAggregator(150*time.Millisecond, func(msg model.AggregatedMessage) {
		mu.Lock()
		defer mu.Unlock()
		flushCount++
		got = &msg
	})

	agg.Push("u1", "first", "", model.IngestMetadata{SenderID: "u1"})

	// Wait 80ms (just over half the window), then push again to reset the timer.
	time.Sleep(80 * time.Millisecond)
	agg.Push("u1", "second", "", model.IngestMetadata{SenderID: "u1"})

	// At 130ms from start: first timer would have fired at 150ms, but was reset.
	// Should not have flushed yet.
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	assert.Equal(t, 0, flushCount, "should not have flushed yet")
	mu.Unlock()

	// Wait for the reset timer to fire (150ms from second push).
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, flushCount, "expected exactly one flush")
	require.NotNil(t, got)
	assert.Equal(t, "first\nsecond", got.Query)
}
