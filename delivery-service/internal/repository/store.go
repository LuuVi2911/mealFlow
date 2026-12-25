package repository

import (
	"context"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) WithTx(ctx context.Context, apply func(*db.Queries) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error { return apply(db.New(tx)) })
}

func (s *Store) Ready(ctx context.Context) error {
	return dbpool.Ready(ctx, s.pool, "SELECT 1 FROM drivers,driver_availability,deliveries,delivery_offers,assignments,command_results,pickup_permissions,review_entries,stall_alerts,delivery_status_history,processed_events,delivery_diagnostics,outbox_events WHERE false")
}

func Timestamp(at time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: at.UTC(), Valid: !at.IsZero()}
}
func NullableText(value string) pgtype.Text { return pgtype.Text{String: value, Valid: value != ""} }

func (s *Store) WithTransaction(ctx context.Context, apply func(pgx.Tx) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, apply)
}

// RecoverySnapshot keeps receipt, diagnostics and ticket outcomes at one primary snapshot.
func (s *Store) RecoverySnapshot(ctx context.Context, apply func(*db.Queries) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		return apply(db.New(tx))
	})
}
