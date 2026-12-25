package application

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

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
