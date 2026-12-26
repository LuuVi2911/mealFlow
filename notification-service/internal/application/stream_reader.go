package application

import (
	"context"
	"log/slog"
	"sync/atomic"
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
	queued time.Time
	cursor StreamCursor
	ctx    context.Context
	reply  chan StreamResult
}

// StreamReader shares a bounded polling queue across one Notification replica.
// Socket writes run in the calling handlers, after the database snapshot closes.
type StreamReader struct {
	stats              streamStats
	rejected, timeouts atomic.Uint64
	pending            chan streamRead
	done               chan struct{}
	read               func(context.Context, []StreamCursor, int32) ([]StreamResult, error)
}

// Only the reader loop updates batch statistics. Handlers count admission
// failures and expired requests independently of the database worker.
type streamStats struct {
	batches, cursors, canceled, resyncs, errors int
	maxWait, maxRead                            time.Duration
}

func (r *StreamReader) report() {
	stats := r.stats
	r.stats = streamStats{}
	rejected, timeouts := r.rejected.Swap(0), r.timeouts.Swap(0)
	if stats.batches == 0 && rejected == 0 && timeouts == 0 && stats.canceled == 0 {
		return
	}
	slog.Info("notification stream reads", "batches", stats.batches, "cursors", stats.cursors,
		"maxWaitUs", stats.maxWait.Microseconds(), "maxReadUs", stats.maxRead.Microseconds(),
		"canceled", stats.canceled, "resyncs", stats.resyncs, "errors", stats.errors,
		"rejected", rejected, "timeouts", timeouts, "queued", len(r.pending))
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
	request := streamRead{queued: time.Now(), cursor: StreamCursor{Recipient: recipient, After: after, Fresh: fresh}, ctx: ctx, reply: make(chan StreamResult, 1)}
	select {
	case r.pending <- request:
	case <-r.done:
		return StreamBatch{}, dbpool.ErrUnavailable
	default:
		r.rejected.Add(1)
		return StreamBatch{}, dbpool.ErrUnavailable
	}
	select {
	case result := <-request.reply:
		return result.Batch, result.Err
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			r.timeouts.Add(1)
		}
		return StreamBatch{}, dbpool.ErrUnavailable
	case <-r.done:
		return StreamBatch{}, dbpool.ErrUnavailable
	}
}

func (r *StreamReader) Run(ctx context.Context) {
	defer close(r.done)
	metrics := time.NewTicker(time.Minute)
	defer metrics.Stop()
	defer r.report()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-metrics.C:
			r.report()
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
			r.stats.maxWait = max(r.stats.maxWait, time.Since(request.queued))
		} else {
			r.stats.canceled++
		}
	}
	if len(active) == 0 {
		return
	}
	snapshot, cancel := context.WithTimeout(ctx, streamReadBudget)
	defer cancel()
	started := time.Now()
	results, err := r.read(snapshot, cursors, StreamPageSize)
	r.stats.maxRead = max(r.stats.maxRead, time.Since(started))
	r.stats.batches++
	r.stats.cursors += len(cursors)
	if err != nil {
		r.stats.errors++
	}
	for i, request := range active {
		if err != nil {
			request.reply <- StreamResult{Err: err}
			continue
		}
		if results[i].Batch.Resync {
			r.stats.resyncs++
		}
		request.reply <- results[i]
	}
}
