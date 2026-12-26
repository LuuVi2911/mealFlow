package application

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
)

func TestStreamReaderPressure(t *testing.T) {
	reader := NewStreamReader(&Notifications{})
	reader.read = func(_ context.Context, cursors []StreamCursor, _ int32) ([]StreamResult, error) {
		return []StreamResult{{Batch: StreamBatch{Resync: true}}}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reader.pending <- streamRead{ctx: ctx}
	reader.readGroup(t.Context(), streamRead{ctx: t.Context(), queued: time.Now().Add(-time.Millisecond), reply: make(chan StreamResult, 1)})
	for range streamQueueSize {
		reader.pending <- streamRead{ctx: ctx}
	}
	if _, err := reader.ReadStream(t.Context(), uuid.New(), 0, true, StreamPageSize); !errors.Is(err, dbpool.ErrUnavailable) {
		t.Fatal(err)
	}
	stats := reader.stats
	if stats.batches != 1 || stats.cursors != 1 || stats.resyncs != 1 || stats.canceled != 1 || stats.maxWait < time.Millisecond || reader.rejected.Load() != 1 {
		t.Fatalf("unexpected stream pressure counters %+v", stats)
	}
}

func TestStreamReaderGroupsQueuedCursors(t *testing.T) {
	ctx := t.Context()
	reader := NewStreamReader(&Notifications{})
	var reads []int
	reader.read = func(_ context.Context, cursors []StreamCursor, limit int32) ([]StreamResult, error) {
		reads = append(reads, len(cursors))
		if limit != StreamPageSize {
			t.Errorf("unexpected page size %d", limit)
		}
		results := make([]StreamResult, len(cursors))
		for i, cursor := range cursors {
			results[i].Batch.HighWater = cursor.After
		}
		return results, nil
	}
	requests := make([]streamRead, streamGroupSize+1)
	for i := range requests {
		requests[i] = streamRead{
			queued: time.Now(),
			cursor: StreamCursor{Recipient: uuid.New(), After: int64(i)},
			ctx:    ctx, reply: make(chan StreamResult, 1),
		}
		reader.pending <- requests[i]
	}
	for range 2 {
		reader.readGroup(ctx, <-reader.pending)
	}
	if len(reads) != 2 || reads[0] != streamGroupSize || reads[1] != 1 {
		t.Fatalf("expected two bounded grouped snapshots, got %v", reads)
	}
	for i, request := range requests {
		select {
		case result := <-request.reply:
			if result.Err != nil || result.Batch.HighWater != int64(i) {
				t.Fatalf("request %d received another cursor: %+v", i, result)
			}
		default:
			t.Fatalf("request %d had no reply", i)
		}
	}
}
