package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/db"
	"github.com/google/uuid"
)

type RebuildIndex interface {
	EnsureIndex(context.Context) error
	AliasTarget(context.Context) (string, error)
	CreateRebuildIndex(context.Context, string) error
	IndexInto(context.Context, string, domain.SearchDocument) error
	VerifyDocuments(context.Context, string, []domain.SearchDocument) error
	CountDocuments(context.Context, string, bool) (int64, error)
	VerifySample(context.Context, string, domain.SearchDocument) error
	SwapAlias(context.Context, string, string) error
}

type RebuildResult struct {
	RunID       uuid.UUID
	TargetIndex string
	Watermark   int64
	Documents   int64
}

type Rebuilder struct {
	store *repository.Store
	index RebuildIndex
}

func NewRebuilder(store *repository.Store, index RebuildIndex) *Rebuilder {
	return &Rebuilder{store: store, index: index}
}

func (r *Rebuilder) Run(ctx context.Context) (RebuildResult, error) {
	var result RebuildResult
	err := r.store.WithRebuildSession(ctx, func(q *db.Queries) error {
		var err error
		result, err = r.rebuild(ctx, q)
		return err
	})
	return result, err
}

func (r *Rebuilder) rebuild(ctx context.Context, q *db.Queries) (result RebuildResult, err error) {
	if err := r.index.EnsureIndex(ctx); err != nil {
		return result, err
	}
	old, err := r.index.AliasTarget(ctx)
	if err != nil {
		return result, err
	}
	if err := q.ReconcileRebuildRuns(ctx, old); err != nil {
		return result, err
	}
	snapshot, err := q.GetProjectionWatermark(ctx)
	if err != nil {
		return result, err
	}
	id := uuid.New()
	target := "mealflow-foods-rebuild-" + id.String()
	result = RebuildResult{RunID: id, TargetIndex: target}
	if err := q.CreateRebuildRun(ctx, db.CreateRebuildRunParams{ID: id, TargetIndex: target, SnapshotWatermark: snapshot}); err != nil {
		return result, err
	}
	swapAttempted := false
	defer func() {
		if err == nil || swapAttempted {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		err = errors.Join(err, recordRebuild(cleanup, q, result, "FAILED"))
	}()
	if err := r.index.CreateRebuildIndex(ctx, target); err != nil {
		return result, err
	}
	if err := r.writeRange(ctx, q, target, 0, snapshot, false); err != nil {
		return result, err
	}
	result.Watermark = snapshot
	if err := recordRebuild(ctx, q, result, "BUILDING"); err != nil {
		return result, err
	}

	// Catch up and validate the large snapshot before blocking projection writers.
	caughtUp, err := q.GetProjectionWatermark(ctx)
	if err != nil {
		return result, err
	}
	if err := r.writeRange(ctx, q, target, snapshot, caughtUp, false); err != nil {
		return result, err
	}
	result.Watermark = caughtUp
	if err := recordRebuild(ctx, q, result, "BUILDING"); err != nil {
		return result, err
	}
	if err := r.validateSnapshot(ctx, q, target, caughtUp); err != nil {
		return result, err
	}

	// The session lock excludes source projection commits only for the final
	// incremental range, count/sample validation and atomic alias switch.
	cutover, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := q.LockProjectionCutover(cutover); err != nil {
		return result, err
	}
	final, err := q.GetProjectionWatermark(cutover)
	if err != nil {
		return result, err
	}
	if err := r.writeRange(cutover, q, target, caughtUp, final, true); err != nil {
		return result, err
	}
	result.Watermark = final
	if err := recordRebuild(cutover, q, result, "VALIDATING"); err != nil {
		return result, err
	}
	counts, err := q.ProjectionCounts(cutover)
	if err != nil {
		return result, err
	}
	if err := r.validateCounts(cutover, target, counts.Total, counts.Archived); err != nil {
		return result, err
	}
	samples, err := q.ListRebuildSamples(cutover)
	if err != nil {
		return result, err
	}
	for _, raw := range samples {
		var doc domain.SearchDocument
		if err := json.Unmarshal(raw, &doc); err != nil {
			return result, err
		}
		if err := r.index.VerifySample(cutover, target, doc); err != nil {
			return result, err
		}
	}
	result.Documents = counts.Total
	// Once a swap is attempted, an interrupted response is ambiguous. A future
	// run reconciles the durable VALIDATING record against the actual alias.
	swapAttempted = true
	if err := r.index.SwapAlias(cutover, old, target); err != nil {
		actual, lookupErr := r.index.AliasTarget(cutover)
		if lookupErr != nil || actual != target {
			return result, errors.Join(err, lookupErr)
		}
	}
	return result, recordRebuild(cutover, q, result, "COMPLETED")
}

func recordRebuild(ctx context.Context, q *db.Queries, result RebuildResult, status string) error {
	return q.UpdateRebuildRun(ctx, db.UpdateRebuildRunParams{ID: result.RunID, Status: status, AppliedWatermark: result.Watermark})
}

func visitDocuments(ctx context.Context, q *db.Queries, after, through int64, visit func([]domain.SearchDocument) error) error {
	const pageSize = 100
	cursor := uuid.Nil
	for {
		rows, err := q.ListRebuildDocuments(ctx, db.ListRebuildDocumentsParams{AfterWatermark: after, ThroughWatermark: through, AfterFood: cursor, PageSize: pageSize})
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		documents := make([]domain.SearchDocument, 0, len(rows))
		for _, row := range rows {
			var doc domain.SearchDocument
			if err := json.Unmarshal(row.Document, &doc); err != nil {
				return err
			}
			if doc.FoodID != row.FoodID || doc.DocumentVersion != row.DocumentVersion {
				return errors.New("invalid rebuild document identity")
			}
			documents = append(documents, doc)
		}
		if err := visit(documents); err != nil {
			return err
		}
		cursor = rows[len(rows)-1].FoodID
		if len(rows) < pageSize {
			return nil
		}
	}
}

func (r *Rebuilder) writeRange(ctx context.Context, q *db.Queries, target string, after, through int64, verify bool) error {
	return visitDocuments(ctx, q, after, through, func(docs []domain.SearchDocument) error {
		for _, doc := range docs {
			if err := r.index.IndexInto(ctx, target, doc); err != nil {
				return err
			}
		}
		if verify {
			return r.index.VerifyDocuments(ctx, target, docs)
		}
		return nil
	})
}

func (r *Rebuilder) validateSnapshot(ctx context.Context, q *db.Queries, target string, through int64) error {
	var total, archived int64
	err := visitDocuments(ctx, q, 0, through, func(docs []domain.SearchDocument) error {
		total += int64(len(docs))
		for _, doc := range docs {
			if doc.Archived {
				archived++
			}
		}
		return r.index.VerifyDocuments(ctx, target, docs)
	})
	if err != nil {
		return err
	}
	return r.validateCounts(ctx, target, total, archived)
}

func (r *Rebuilder) validateCounts(ctx context.Context, target string, total, archived int64) error {
	for _, expected := range []struct {
		archived bool
		count    int64
	}{{false, total}, {true, archived}} {
		got, err := r.index.CountDocuments(ctx, target, expected.archived)
		if err != nil {
			return err
		}
		if got != expected.count {
			return fmt.Errorf("rebuild count mismatch: archived_only=%t got=%d want=%d", expected.archived, got, expected.count)
		}
	}
	return nil
}
