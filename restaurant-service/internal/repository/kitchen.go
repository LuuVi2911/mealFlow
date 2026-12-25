package repository

import (
	"context"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) WithTx(ctx context.Context, apply func(*db.Queries) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error { return apply(db.New(tx)) })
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
