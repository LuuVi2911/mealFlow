package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// QuoteSnapshot reads the menu, availability and opening interval in one SQL
// statement. No row locks, remote calls or stock updates are involved.
func (s *Store) QuoteSnapshot(ctx context.Context, id uuid.UUID, foodIDs []uuid.UUID, at time.Time) (domain.QuoteSnapshot, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return domain.QuoteSnapshot{}, err
	}
	defer conn.Release()
	row, err := db.New(conn).GetRestaurantQuote(ctx, db.GetRestaurantQuoteParams{RestaurantID: id, FoodIds: foodIDs, QuotedAt: pgtype.Timestamptz{Time: at.UTC(), Valid: true}})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.QuoteSnapshot{}, domain.ErrRestaurantNotFound
	}
	if err != nil {
		return domain.QuoteSnapshot{}, fmt.Errorf("read restaurant quote snapshot: %w", err)
	}
	result := domain.QuoteSnapshot{RestaurantID: row.RestaurantID, PickupID: row.PickupID, PickupZone: row.PickupZone, MenuVersion: row.MenuVersion}
	if row.ValidUntil.Valid {
		result.ValidUntil = row.ValidUntil.Time.UTC()
	}
	if err := json.Unmarshal(row.Items, &result.Foods); err != nil {
		return domain.QuoteSnapshot{}, fmt.Errorf("decode quote items: %w", err)
	}
	return result, nil
}
