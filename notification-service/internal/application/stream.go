package application

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/google/uuid"
)

var ErrInvalidCursor = errors.New("cursor exceeds recipient high water")

type StreamBatch struct {
	HighWater int64
	Resync    bool
	Entries   []domain.NotificationView
}

type StreamCursor struct {
	Recipient uuid.UUID
	After     int64
	Fresh     bool
}

type StreamResult struct {
	Batch StreamBatch
	Err   error
}

func (n *Notifications) ReadStream(ctx context.Context, recipient uuid.UUID, after int64, fresh bool, limit int32) (StreamBatch, error) {
	results, err := n.ReadStreams(ctx, []StreamCursor{{Recipient: recipient, After: after, Fresh: fresh}}, limit)
	if err != nil {
		return StreamBatch{}, err
	}
	return results[0].Batch, results[0].Err
}

// ReadStreams takes one consistent snapshot for all cursors and returns results
// in request order, including for different cursors owned by the same recipient.
func (n *Notifications) ReadStreams(ctx context.Context, cursors []StreamCursor, limit int32) ([]StreamResult, error) {
	params := db.ReadStreamPagesParams{
		Recipients: make([]uuid.UUID, len(cursors)), AfterCursors: make([]int64, len(cursors)),
		Fresh: make([]bool, len(cursors)), PageSize: limit,
	}
	for i, cursor := range cursors {
		params.Recipients[i], params.AfterCursors[i], params.Fresh[i] = cursor.Recipient, cursor.After, cursor.Fresh
	}
	var pages []db.ReadStreamPagesRow
	if err := n.store.WithSnapshot(ctx, func(q *db.Queries) error {
		var err error
		pages, err = q.ReadStreamPages(ctx, params)
		return err
	}); err != nil {
		return nil, err
	}
	if len(pages) != len(cursors) {
		return nil, errors.New("stream page count does not match cursor count")
	}
	results := make([]StreamResult, len(cursors))
	for i, page := range pages {
		if page.Ordinal != int64(i+1) {
			return nil, errors.New("stream pages are out of request order")
		}
		results[i].Batch, results[i].Err = streamPage(cursors[i], page, limit)
	}
	return results, nil
}

func streamPage(cursor StreamCursor, page db.ReadStreamPagesRow, limit int32) (StreamBatch, error) {
	batch := StreamBatch{HighWater: page.HighWater}
	after := cursor.After
	if after < 0 || after > page.HighWater {
		return batch, ErrInvalidCursor
	}
	if cursor.Fresh || after < page.RetentionFloor || page.Oldest == 0 && after < page.HighWater || page.Oldest > 0 && after < page.Oldest-1 {
		batch.Resync = true
		return batch, nil
	}
	var rows []struct {
		domain.NotificationView
		Visible bool `json:"streamVisible"`
	}
	if err := json.Unmarshal(page.Entries, &rows); err != nil {
		return batch, err
	}
	previous := after
	for _, row := range rows {
		if row.Cursor-1 != previous {
			batch.Resync = true
			batch.Entries = nil
			return batch, nil
		}
		row.StreamVisible = row.Visible
		batch.Entries = append(batch.Entries, row.NotificationView)
		previous = row.Cursor
	}
	if len(rows) < int(limit) && previous < page.HighWater {
		batch.Resync = true
		batch.Entries = nil
	}
	return batch, nil
}
