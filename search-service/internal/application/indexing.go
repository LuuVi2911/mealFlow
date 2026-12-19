package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type DocumentIndexer interface {
	Index(context.Context, domain.SearchDocument) error
}

type Indexer struct {
	store *repository.Store
	index DocumentIndexer
}

func NewIndexer(store *repository.Store, index DocumentIndexer) *Indexer {
	return &Indexer{store: store, index: index}
}

func (w *Indexer) RunOnce(ctx context.Context) (bool, error) {
	var job db.IndexingJob
	err := w.store.WithTx(ctx, func(q *db.Queries) error {
		due, err := q.LockDueIndexingJob(ctx)
		if err != nil {
			return err
		}
		now, err := q.DatabaseClock(ctx)
		if err != nil {
			return err
		}
		job, err = q.LeaseIndexingJob(ctx, db.LeaseIndexingJobParams{ID: due.ID, Token: pgtype.UUID{Bytes: uuid.New(), Valid: true}, Until: repository.Timestamp(now.Time.Add(15 * time.Second))})
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim indexing job: %w", err)
	}
	var document domain.SearchDocument
	indexErr := json.Unmarshal(job.Document, &document)
	if indexErr == nil && (document.DocumentVersion != job.DocumentVersion || document.FoodID != job.FoodID) {
		indexErr = errors.New("invalid indexing job identity")
	}
	if indexErr == nil {
		indexErr = w.index.Index(ctx, document)
	}
	// A crash or cancellation after the external write leaves the lease recoverable.
	err = w.store.WithTx(ctx, func(q *db.Queries) error {
		current, err := q.LockIndexingJob(ctx, job.ID)
		if err != nil {
			return err
		}
		now, err := q.DatabaseClock(ctx)
		if err != nil {
			return err
		}
		if current.Status != "LEASED" || current.LeaseToken != job.LeaseToken || !current.LeaseUntil.Time.After(now.Time) {
			return nil
		}
		if indexErr == nil {
			return q.CompleteIndexingJob(ctx, db.CompleteIndexingJobParams{ID: job.ID, At: now})
		}
		if err := q.RecordIndexingFailure(ctx, db.RecordIndexingFailureParams{JobID: job.ID, Attempt: current.Attempts + 1, ErrorCode: "INDEX_WRITE_FAILED", RecordedAt: now}); err != nil {
			return err
		}
		delay := time.Duration(1<<min(current.Attempts, 3)) * 500 * time.Millisecond
		return q.RetryIndexingJob(ctx, db.RetryIndexingJobParams{ID: job.ID, NextAt: repository.Timestamp(now.Time.Add(delay))})
	})
	if err != nil {
		return true, fmt.Errorf("finalize indexing job: %w", err)
	}
	return true, nil
}

func (w *Indexer) Run(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		claimed, err := w.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("search indexing worker could not process job")
		}
		if claimed && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
