-- name: DatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: ClaimReceipt :one
INSERT INTO processed_events(event_id,fingerprint) VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING RETURNING *;

-- name: GetReceipt :one
SELECT * FROM processed_events WHERE event_id=$1;

-- name: InsertDiagnostic :exec
INSERT INTO search_diagnostics(topic,partition,offset_no,event_id,order_id,reason,event_key,event_bytes,event_headers,broker_timestamp,correlation_id,disposition,next_attempt_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(topic,partition,offset_no) DO NOTHING;

-- name: LockProjectionClock :one
SELECT watermark FROM projection_clock WHERE id=true FOR UPDATE;

-- name: AdvanceProjectionClock :one
UPDATE projection_clock SET watermark=watermark+1 WHERE id=true RETURNING watermark;

-- name: EnsureRestaurant :exec
INSERT INTO restaurant_projections(id,source_version,name,description,pickup_id,zone,archived) VALUES($1,0,'','','','',true) ON CONFLICT(id) DO NOTHING;

-- name: GetRestaurantProjection :one
SELECT * FROM restaurant_projections WHERE id=$1;

-- name: UpdateRestaurantProjection :one
UPDATE restaurant_projections SET source_version=sqlc.arg(source_version),name=sqlc.arg(name),description=sqlc.arg(description),pickup_id=sqlc.arg(pickup_id),zone=sqlc.arg(zone),archived=sqlc.arg(archived),source_fingerprint=sqlc.arg(source_fingerprint)
WHERE id=sqlc.arg(id) AND source_version<sqlc.arg(source_version) RETURNING *;

-- name: GetFoodProjection :one
SELECT * FROM food_projections WHERE id=$1;

-- name: UpsertFoodProjection :one
INSERT INTO food_projections(id,restaurant_id,source_version,document_version,watermark,name,description,unit_price_minor,currency,category_id,available,archived,source_fingerprint,popularity)
VALUES($1,$2,$3,1,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
ON CONFLICT(id) DO UPDATE SET source_version=EXCLUDED.source_version,document_version=food_projections.document_version+1,watermark=EXCLUDED.watermark,name=EXCLUDED.name,description=EXCLUDED.description,unit_price_minor=EXCLUDED.unit_price_minor,currency=EXCLUDED.currency,category_id=EXCLUDED.category_id,available=EXCLUDED.available,archived=EXCLUDED.archived,source_fingerprint=EXCLUDED.source_fingerprint
WHERE food_projections.source_version<EXCLUDED.source_version AND food_projections.restaurant_id=EXCLUDED.restaurant_id RETURNING *;

-- name: BumpRestaurantFoods :many
UPDATE food_projections SET document_version=document_version+1,watermark=sqlc.arg(watermark)
WHERE restaurant_id=sqlc.arg(restaurant_id) RETURNING *;

-- name: InsertIndexingJob :exec
INSERT INTO indexing_jobs(id,food_id,document_version,watermark,document,status,next_attempt_at,created_at)
VALUES($1,$2,$3,$4,$5,'PENDING',$6,$6);
