package repository

import (
	"context"
	"time"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) WithTx(ctx context.Context, apply func(*db.Queries) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return apply(db.New(tx)) })
}

func (s *Store) Ready(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "SELECT 1 FROM drivers,driver_availability,deliveries,delivery_offers,assignments,command_results,pickup_permissions,review_entries,stall_alerts,delivery_status_history,processed_events,delivery_diagnostics,outbox_events WHERE false")
	return err
}

func Timestamp(at time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: at.UTC(), Valid: !at.IsZero()}
}
func NullableText(value string) pgtype.Text { return pgtype.Text{String: value, Valid: value != ""} }
