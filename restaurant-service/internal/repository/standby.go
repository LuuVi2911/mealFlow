package repository

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func freshHeartbeat(age time.Duration) bool {
	return age >= 0 && age <= 2*time.Second
}

// ConfigureBrowse binds the reader to this primary's replicated identity before serving traffic.
func (s *Store) ConfigureBrowse(ctx context.Context, reader *pgxpool.Pool) error {
	if reader.Config().ConnConfig.User == s.pool.Config().ConnConfig.User {
		return errors.New("browse requires separate credentials")
	}
	id, err := s.heartbeat(ctx)
	if err != nil {
		return err
	}
	s.source = id
	s.reader = reader
	return nil
}

func (s *Store) heartbeat(ctx context.Context) (uuid.UUID, error) {
	c, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return uuid.Nil, err
	}
	defer c.Release()
	return db.New(c).WriteHeartbeat(ctx)
}

func (s *Store) RunHeartbeat(ctx context.Context) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	metrics := time.NewTicker(time.Minute)
	defer metrics.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-metrics.C:
			slog.Info("restaurant public reads", "replica", s.replicaReads.Load(), "fallback", s.fallbacks.Load(),
				"readerConnections", s.reader.Stat().TotalConns(), "writerConnections", s.pool.Stat().TotalConns())
		case <-ticker.C:
			work, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			id, err := s.heartbeat(work)
			cancel()
			if err != nil || id != s.source {
				slog.Warn("restaurant replication heartbeat unavailable")
			}
		}
	}
}

// Only public catalog reads may use this path. Keep the parent deadline for fallback.
func browse[T any](ctx context.Context, s *Store, read func(context.Context, *db.Queries) (T, error)) (T, error) {
	if s.reader != nil {
		probe, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		c, err := dbpool.Acquire(probe, s.reader)
		if err == nil {
			q := db.New(c)
			started := time.Now()
			lag, probeErr := q.BrowseLag(probe, s.source)
			age := time.Duration(lag) * time.Microsecond
			if probeErr == nil && freshHeartbeat(age) {
				row, readErr := read(probe, q)
				// Include the probe and read in the age bound, even for a missing row.
				if (readErr == nil || errors.Is(readErr, pgx.ErrNoRows)) && freshHeartbeat(age+time.Since(started)) {
					c.Release()
					cancel()
					s.replicaReads.Add(1)
					return row, readErr
				}
			}
			c.Release()
		}
		cancel()
		s.fallbacks.Add(1)
	}
	c, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		var zero T
		return zero, errors.Join(dbpool.ErrUnavailable, err)
	}
	defer c.Release()
	return read(ctx, db.New(c))
}
