package repository

import (
	"context"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) WithTx(ctx context.Context, apply func(*db.Queries) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error { return apply(db.New(tx)) })
}

// WithSnapshot gives stream reads one consistent recipient cursor window and
// batch. The transaction closes before any response is written.
func (s *Store) WithSnapshot(ctx context.Context, apply func(*db.Queries) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error { return apply(db.New(tx)) })
}

func (s *Store) Ready(ctx context.Context) error {
	return dbpool.Ready(ctx, s.pool, "SELECT 1 FROM recipient_cursors,recipient_order_versions,recipient_driver_versions,notifications,notification_deliveries,simulated_send_receipts,processed_events,notification_diagnostics,outbox_events WHERE false")
}

func Timestamp(at time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: at.UTC(), Valid: !at.IsZero()}
}
func NullableText(value string) pgtype.Text { return pgtype.Text{String: value, Valid: value != ""} }

func (s *Store) WithTransaction(ctx context.Context, apply func(pgx.Tx) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, apply)
}
