package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/google/uuid"
)

type StreamPolicy struct {
	PollInterval, HeartbeatInterval, WriteTimeout time.Duration
	MaxConnections                                int
	Reader                                        StreamReader
}

type StreamReader interface {
	ReadStream(context.Context, uuid.UUID, int64, bool, int32) (application.StreamBatch, error)
}

func DefaultStreamPolicy() StreamPolicy {
	return StreamPolicy{PollInterval: 250 * time.Millisecond, HeartbeatInterval: 15 * time.Second, WriteTimeout: 5 * time.Second, MaxConnections: 256}
}

const streamBatchSize = application.StreamPageSize

func lastEventID(r *http.Request) (int64, bool, error) {
	values := r.Header.Values("Last-Event-ID")
	if len(values) == 0 {
		return 0, true, nil
	}
	if len(values) != 1 || len(values[0]) == 0 {
		return 0, false, application.ErrInvalidCursor
	}
	for _, c := range values[0] {
		if c < '0' || c > '9' {
			return 0, false, application.ErrInvalidCursor
		}
	}
	cursor, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil {
		return 0, false, application.ErrInvalidCursor
	}
	return cursor, false, nil
}

func (h handler) stream(policy StreamPolicy) http.HandlerFunc {
	connections := make(chan struct{}, policy.MaxConnections)
	return func(w http.ResponseWriter, r *http.Request) {
		recipient, claims, ok := h.authenticate(w, r)
		if !ok {
			return
		}
		after, fresh, err := lastEventID(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, "INVALID_CURSOR")
			return
		}
		select {
		case connections <- struct{}{}:
			defer func() { <-connections }()
		default:
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "STREAM_UNAVAILABLE")
			return
		}
		ctx, cancel := context.WithDeadline(r.Context(), claims.ExpiresAt.Time)
		defer cancel()
		initial, err := policy.Reader.ReadStream(ctx, recipient, after, fresh, streamBatchSize)
		if errors.Is(err, application.ErrInvalidCursor) {
			writeError(w, http.StatusBadRequest, "INVALID_CURSOR")
			return
		}
		if err != nil {
			writeFailure(w, err)
			return
		}
		// Check write-deadline support before starting the HTTP stream. Each
		// subsequent write and flush has its own bounded deadline.
		controller := http.NewResponseController(w)
		if err := controller.SetWriteDeadline(time.Time{}); err != nil {
			writeError(w, http.StatusInternalServerError, "STREAM_UNAVAILABLE")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		output := streamOutput{writer: w, controller: controller, timeout: policy.WriteTimeout}
		if err := output.write(ctx, ""); err != nil {
			return
		}
		h.runStream(ctx, recipient, after, initial, policy, output)
	}
}

type streamOutput struct {
	writer     http.ResponseWriter
	controller *http.ResponseController
	timeout    time.Duration
}

func (o streamOutput) write(ctx context.Context, frame string) (err error) {
	defer func() {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			slog.Info("notification stream write timeout")
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(o.timeout)
	if expires, ok := ctx.Deadline(); ok && expires.Before(deadline) {
		deadline = expires
	}
	if err := o.controller.SetWriteDeadline(deadline); err != nil {
		return err
	}
	if frame != "" {
		if _, err := fmt.Fprint(o.writer, frame); err != nil {
			return err
		}
	}
	if err := o.controller.Flush(); err != nil {
		return err
	}
	return o.controller.SetWriteDeadline(time.Time{})
}

func (h handler) runStream(ctx context.Context, recipient uuid.UUID, after int64, batch application.StreamBatch, policy StreamPolicy, output streamOutput) {
	poll := time.NewTicker(policy.PollInterval)
	defer poll.Stop()
	heartbeat := time.NewTicker(policy.HeartbeatInterval)
	defer heartbeat.Stop()
	for ctx.Err() == nil {
		if batch.Resync {
			raw, err := json.Marshal(map[string]any{"cursor": batch.HighWater, "resync": true})
			if err != nil {
				return
			}
			if err := output.write(ctx, fmt.Sprintf("id: %d\nevent: resync\ndata: %s\n\n", batch.HighWater, raw)); err != nil {
				return
			}
			after = batch.HighWater
		} else {
			for _, entry := range batch.Entries {
				after = entry.Cursor
				if !entry.StreamVisible {
					continue
				}
				raw, err := entry.StreamData()
				if err != nil {
					return
				}
				if err := output.write(ctx, fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", entry.Cursor, entry.Type, raw)); err != nil {
					return
				}
			}
		}
		if len(batch.Entries) < int(streamBatchSize) {
			select {
			case <-ctx.Done():
				return
			case <-heartbeat.C:
				if err := output.write(ctx, ": heartbeat\n\n"); err != nil {
					return
				}
			case <-poll.C:
			}
		}
		if len(batch.Entries) >= int(streamBatchSize) {
			select {
			case <-heartbeat.C:
				if err := output.write(ctx, ": heartbeat\n\n"); err != nil {
					return
				}
			default:
			}
		}
		var err error
		batch, err = policy.Reader.ReadStream(ctx, recipient, after, false, streamBatchSize)
		if err != nil {
			return
		}
	}
}
