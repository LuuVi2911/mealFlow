-- name: LockArchiveEvent :exec
SELECT pg_advisory_xact_lock(1296453960, hashtext($1::text));

-- name: InsertArchiveObservation :execrows
INSERT INTO event_archive(topic,partition,offset_no,event_key,event_bytes,event_headers,broker_timestamp,occurred_at,event_id,event_type,event_version,producer,aggregate_id,aggregate_version,order_id,partition_key,correlation_id,causation_id,json_valid,contract_valid,route_valid,metadata_valid,event_id_hash,order_id_hash,correlation_id_hash,causation_id_hash)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,
sha256(convert_to($9::text,'UTF8')),sha256(convert_to($15::text,'UTF8')),sha256(convert_to($17::text,'UTF8')),sha256(convert_to($18::text,'UTF8')))
ON CONFLICT (topic,partition,offset_no) DO NOTHING;

-- name: InsertArchiveLogicalEvent :execrows
INSERT INTO archive_logical_events(event_id,topic,partition,offset_no,event_id_hash) VALUES ($1,$2,$3,$4,sha256(convert_to($1::text,'UTF8')))
ON CONFLICT (event_id_hash) DO NOTHING;

-- name: GetArchiveLogicalEvent :one
SELECT l.event_id,a.event_key,a.event_bytes FROM archive_logical_events AS l
JOIN event_archive AS a USING (topic,partition,offset_no)
WHERE l.event_id_hash=sha256(convert_to(sqlc.arg(event_id)::text,'UTF8'));

-- name: InsertArchiveConflict :exec
INSERT INTO archive_conflicts(topic,partition,offset_no,event_id,reason) VALUES ($1,$2,$3,$4,$5);

-- name: ArchiveByCoordinate :one
SELECT sqlc.embed(a),(c.topic IS NOT NULL)::boolean AS conflict
FROM event_archive AS a LEFT JOIN archive_conflicts AS c USING(topic,partition,offset_no)
WHERE a.topic=$1 AND a.partition=$2 AND a.offset_no=$3;

-- name: ArchiveByOrder :many
SELECT sqlc.embed(a),(c.topic IS NOT NULL)::boolean AS conflict
FROM event_archive AS a LEFT JOIN archive_conflicts AS c USING(topic,partition,offset_no)
WHERE a.order_id_hash=sha256(convert_to(sqlc.arg(order_id)::text,'UTF8')) AND a.order_id=sqlc.arg(order_id)
ORDER BY a.occurred_at ASC NULLS LAST,a.topic,a.partition,a.offset_no LIMIT sqlc.arg(page_size);

-- name: ArchiveByCorrelation :many
SELECT sqlc.embed(a),(c.topic IS NOT NULL)::boolean AS conflict
FROM event_archive AS a LEFT JOIN archive_conflicts AS c USING(topic,partition,offset_no)
WHERE a.correlation_id_hash=sha256(convert_to(sqlc.arg(correlation_id)::text,'UTF8')) AND a.correlation_id=sqlc.arg(correlation_id)
ORDER BY a.occurred_at ASC NULLS LAST,a.topic,a.partition,a.offset_no LIMIT sqlc.arg(page_size);

-- name: InsertPriorArchiveConflicts :execrows
INSERT INTO archive_conflicts(topic,partition,offset_no,event_id,reason)
SELECT topic,partition,offset_no,event_id,'INCONSISTENT_EVENT_BYTES'
FROM event_archive
WHERE event_id_hash=sha256(convert_to(sqlc.arg(event_id)::text,'UTF8')) AND event_id=sqlc.arg(event_id)
AND (event_bytes IS DISTINCT FROM sqlc.narg(event_bytes)::bytea OR event_key IS DISTINCT FROM sqlc.narg(event_key)::bytea)
ON CONFLICT (topic,partition,offset_no) DO NOTHING;

-- name: ArchiveByCausation :many
SELECT sqlc.embed(a),(c.topic IS NOT NULL)::boolean AS conflict
FROM event_archive AS a LEFT JOIN archive_conflicts AS c USING(topic,partition,offset_no)
WHERE a.causation_id_hash=sha256(convert_to(sqlc.arg(causation_id)::text,'UTF8')) AND a.causation_id=sqlc.arg(causation_id)
ORDER BY a.occurred_at ASC NULLS LAST,a.topic,a.partition,a.offset_no LIMIT sqlc.arg(page_size);

-- name: ArchiveByEventID :many
SELECT sqlc.embed(a),(c.topic IS NOT NULL)::boolean AS conflict
FROM event_archive AS a LEFT JOIN archive_conflicts AS c USING(topic,partition,offset_no)
WHERE a.event_id_hash=sha256(convert_to(sqlc.arg(event_id)::text,'UTF8')) AND a.event_id=sqlc.arg(event_id)
ORDER BY a.occurred_at ASC NULLS LAST,a.topic,a.partition,a.offset_no LIMIT sqlc.arg(page_size);
