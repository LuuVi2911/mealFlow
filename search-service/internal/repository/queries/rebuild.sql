-- name: LockProjectionWriters :exec
SELECT pg_advisory_xact_lock_shared(1296453960,3101);

-- name: TryRebuildLock :one
SELECT pg_try_advisory_lock(1296453960,3102)::boolean AS locked;

-- name: LockProjectionCutover :exec
SELECT pg_advisory_lock(1296453960,3101);

-- name: UnlockSearchSession :exec
SELECT pg_advisory_unlock_all();

-- name: GetProjectionWatermark :one
SELECT watermark FROM projection_clock WHERE id=true;

-- name: ListRebuildDocuments :many
SELECT DISTINCT ON(food_id) food_id,document_version,document
FROM indexing_jobs
WHERE watermark>sqlc.arg(after_watermark) AND watermark<=sqlc.arg(through_watermark)
  AND food_id>sqlc.arg(after_food)
ORDER BY food_id,document_version DESC LIMIT sqlc.arg(page_size);

-- name: ProjectionCounts :one
SELECT count(*)::bigint AS total,
       count(*) FILTER(WHERE f.archived OR r.archived OR r.source_version=0)::bigint AS archived
FROM food_projections f JOIN restaurant_projections r ON r.id=f.restaurant_id;

-- name: ReconcileRebuildRuns :exec
UPDATE reindex_runs SET status=CASE WHEN target_index=sqlc.arg(active_index) THEN 'COMPLETED' ELSE 'FAILED' END,
    updated_at=clock_timestamp()
WHERE status IN ('BUILDING','VALIDATING') OR (target_index=sqlc.arg(active_index) AND status='FAILED');

-- name: CreateRebuildRun :exec
INSERT INTO reindex_runs(id,target_index,status,snapshot_watermark,applied_watermark,created_at,updated_at)
VALUES($1,$2,'BUILDING',$3,0,clock_timestamp(),clock_timestamp());

-- name: UpdateRebuildRun :exec
UPDATE reindex_runs SET status=sqlc.arg(status),applied_watermark=sqlc.arg(applied_watermark),updated_at=clock_timestamp()
WHERE id=sqlc.arg(id);

-- name: ListRebuildSamples :many
SELECT DISTINCT ON(hidden) sample.document
FROM (
    SELECT (f.archived OR r.archived OR r.source_version=0) AS hidden,f.id,j.document
    FROM food_projections f JOIN restaurant_projections r ON r.id=f.restaurant_id
    JOIN indexing_jobs j ON j.food_id=f.id AND j.document_version=f.document_version
) AS sample
ORDER BY hidden,id;
