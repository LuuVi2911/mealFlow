package application

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const DefaultKitchenStallTarget = 5 * time.Minute

func (w *Workflow) AlertKitchen(ctx context.Context, store *repository.Store, target time.Duration) (bool, error) {
	if target <= 0 {
		return false, errors.New("kitchen stall target must be positive")
	}
	var changed bool
	var orderID uuid.UUID
	err := store.WithTx(ctx, func(q *db.Queries) error {
		now, err := w.clock(ctx, q)
		if err != nil {
			return err
		}
		row, err := q.LockStalledKitchen(ctx, repository.Timestamp(now.Add(-target)))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		now, err = w.clock(ctx, q)
		if err != nil {
			return err
		}
		count, err := q.InsertKitchenStallAlert(ctx, db.InsertKitchenStallAlertParams{OrderID: row.ID, KitchenStatus: row.KitchenStatus.String, AlertedAt: repository.Timestamp(now)})
		changed = count == 1
		orderID = row.ID
		return err
	})
	if err == nil && changed {
		slog.WarnContext(ctx, "order kitchen stalled", "orderId", orderID)
	}
	return changed && err == nil, err
}

func (w *Workflow) RunKitchenAlerts(ctx context.Context, store *repository.Store, target time.Duration) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		changed, err := w.AlertKitchen(attempt, store, target)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "kitchen stall check retry scheduled")
		}
		if changed {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
