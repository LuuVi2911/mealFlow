package application

import (
	"context"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
)

const (
	StreamPageSize   int32 = 50
	streamQueueSize        = 256
	streamGroupSize        = 32
	streamGroupDelay       = 20 * time.Millisecond
	streamReadBudget       = time.Second
)

type streamRead struct {
	cursor StreamCursor
	ctx    context.Context
	reply  chan StreamResult
}

// StreamReader shares a bounded polling queue across one Notification replica.
// Socket writes run in the calling handlers, after the database snapshot closes.
type StreamReader struct {
	pending chan streamRead
	done    chan struct{}
	read    func(context.Context, []StreamCursor, int32) ([]StreamResult, error)
}

func NewStreamReader(notifications *Notifications) *StreamReader {
	return &StreamReader{
		pending: make(chan streamRead, streamQueueSize), done: make(chan struct{}),
		read: notifications.ReadStreams,
	}
}

func (r *StreamReader) ReadStream(ctx context.Context, recipient uuid.UUID, after int64, fresh bool, limit int32) (StreamBatch, error) {
	if limit != StreamPageSize {
		return StreamBatch{}, dbpool.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, streamReadBudget)
	defer cancel()
	request := streamRead{cursor: StreamCursor{Recipient: recipient, After: after, Fresh: fresh}, ctx: ctx, reply: make(chan StreamResult, 1)}
	select {
	case r.pending <- request:
	case <-r.done:
		return StreamBatch{}, dbpool.ErrUnavailable
	default:
		return StreamBatch{}, dbpool.ErrUnavailable
	}
	select {
	case result := <-request.reply:
		return result.Batch, result.Err
	case <-ctx.Done():
		return StreamBatch{}, dbpool.ErrUnavailable
	case <-r.done:
		return StreamBatch{}, dbpool.ErrUnavailable
	}
}

func (r *StreamReader) Run(ctx context.Context) {
	defer close(r.done)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case first := <-r.pending:
			r.readGroup(ctx, first)
		}
	}
}

func (r *StreamReader) readGroup(ctx context.Context, first streamRead) {
	group := []streamRead{first}
	timer := time.NewTimer(streamGroupDelay)
	defer timer.Stop()
collect:
	for len(group) < streamGroupSize {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			break collect
		case request := <-r.pending:
			group = append(group, request)
		}
	}
	active := group[:0]
	cursors := make([]StreamCursor, 0, len(group))
	for _, request := range group {
		if request.ctx.Err() == nil {
			active = append(active, request)
			cursors = append(cursors, request.cursor)
		}
	}
	if len(active) == 0 {
		return
	}
	snapshot, cancel := context.WithTimeout(ctx, streamReadBudget)
	defer cancel()
	results, err := r.read(snapshot, cursors, StreamPageSize)
	for i, request := range active {
		if err != nil {
			request.reply <- StreamResult{Err: err}
			continue
		}
		request.reply <- results[i]
	}
}
