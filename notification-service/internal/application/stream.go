package application

import (
	"context"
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

// ReadStream captures the cursor window and bounded batch in a consistent
// read-only snapshot. An absent retained prefix or interior gap requires a
// fresh REST snapshot at the current recipient high-water cursor.
func (n *Notifications) ReadStream(ctx context.Context, recipient uuid.UUID, after int64, fresh bool, limit int32) (StreamBatch, error) {
	var batch StreamBatch
	err := n.store.WithSnapshot(ctx, func(q *db.Queries) error {
		window, err := q.GetCursorWindow(ctx, recipient)
		if err != nil {
			return err
		}
		batch.HighWater = window.HighWater
		if after < 0 || after > window.HighWater {
			return ErrInvalidCursor
		}
		if fresh || after < window.RetentionFloor || window.Oldest == 0 && after < window.HighWater || window.Oldest > 0 && after < window.Oldest-1 {
			batch.Resync = true
			return nil
		}
		rows, err := q.ListNotifications(ctx, db.ListNotificationsParams{RecipientID: recipient, AfterCursor: after, PageSize: limit})
		if err != nil {
			return err
		}
		previous := after
		for _, row := range rows {
			if row.Cursor-1 != previous {
				batch.Resync = true
				batch.Entries = nil
				return nil
			}
			batch.Entries = append(batch.Entries, view(row))
			previous = row.Cursor
		}
		if len(rows) < int(limit) && previous < window.HighWater {
			batch.Resync = true
			batch.Entries = nil
		}
		return nil
	})
	return batch, err
}
