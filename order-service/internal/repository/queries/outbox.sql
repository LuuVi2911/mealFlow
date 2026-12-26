-- name: TryOutboxLeadership :one
SELECT pg_try_advisory_lock($1::bigint)::boolean AS acquired;

-- name: NextUnpublishedEvent :one
SELECT event_id, topic, partition_key, event_bytes
FROM outbox_events
WHERE published_at IS NULL
ORDER BY aggregate_id, aggregate_version, ordinal
LIMIT 1;

-- name: PendingOutboxBatch :many
SELECT event_id, topic, partition_key, event_bytes
FROM outbox_events
WHERE published_at IS NULL
ORDER BY aggregate_id, aggregate_version, ordinal
LIMIT 16;

-- name: MarkEventPublished :execrows
UPDATE outbox_events
SET published_at = clock_timestamp()
WHERE event_id = $1 AND published_at IS NULL;

-- name: OldestPendingAge :one
SELECT COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(created_at))), 0)::float8 AS age_seconds
FROM outbox_events
WHERE published_at IS NULL;
