package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/db"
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
	return dbpool.Ready(ctx, s.pool, "SELECT indexing_jobs.lease_token,indexing_jobs.lease_until,indexing_jobs.completed_at FROM projection_clock,restaurant_projections,food_projections,indexing_jobs,indexing_failures,reindex_runs,processed_events,search_diagnostics,delivered_orders,food_popularity WHERE false")
}

func Timestamp(at time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: at.UTC(), Valid: !at.IsZero()}
}
func NullableText(value string) pgtype.Text { return pgtype.Text{String: value, Valid: value != ""} }

var ErrRebuildInProgress = errors.New("search rebuild already in progress")

// WithRebuildSession holds a dedicated PostgreSQL session, never a transaction,
// while Elasticsearch is called. Session advisory locks cannot leak back into
// the pool, even when cancellation interrupts lock acquisition.
func (s *Store) WithRebuildSession(ctx context.Context, run func(*db.Queries) error) (err error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return fmt.Errorf("acquire rebuild session: %w", err)
	}
	defer conn.Release()
	q := db.New(conn)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if unlockErr := q.UnlockSearchSession(cleanup); unlockErr != nil {
			closeErr := conn.Hijack().Close(cleanup)
			err = errors.Join(err, fmt.Errorf("release rebuild locks: %w", unlockErr), closeErr)
		}
	}()
	locked, err := q.TryRebuildLock(ctx)
	if err != nil {
		return err
	}
	if !locked {
		return ErrRebuildInProgress
	}
	return run(q)
}

func (s *Store) WithTransaction(ctx context.Context, apply func(pgx.Tx) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, apply)
}
