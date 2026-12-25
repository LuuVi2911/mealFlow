-- name: ClaimReceipt :one
INSERT INTO processed_events (consumer_name,event_id,fingerprint) VALUES ($1,$2,sha256(sqlc.arg(raw)::bytea))
ON CONFLICT (consumer_name,event_id) DO NOTHING RETURNING event_id;

-- name: DeferWorkflowEvent :exec
INSERT INTO pending_events(consumer_name,event_id,order_id,dependency,event_bytes,topic,partition,offset_no,next_attempt_at,event_key,event_headers,broker_timestamp)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12);

-- name: LockDueWorkflowEvent :one
SELECT * FROM pending_events WHERE consumer_name=$1 AND next_attempt_at <= $2
ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: RescheduleWorkflowEvent :execrows
UPDATE pending_events SET dependency=$3,attempts=attempts+1,next_attempt_at=$4
WHERE consumer_name=$1 AND event_id=$2;

-- name: DeletePendingWorkflowEvent :execrows
DELETE FROM pending_events WHERE consumer_name=$1 AND event_id=$2;

-- name: InsertWorkflowDiagnostic :exec
INSERT INTO workflow_diagnostics(consumer_name,topic,partition,offset_no,event_id,order_id,event_key,event_bytes,event_headers,broker_timestamp,reason,correlation_id,first_failed_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,clock_timestamp())
ON CONFLICT (consumer_name,topic,partition,offset_no) DO NOTHING;

-- name: ReceiptConflict :one
SELECT coalesce(fingerprint<>sha256(sqlc.arg(raw)::bytea),false)::boolean AS conflict
FROM processed_events WHERE consumer_name=$1 AND event_id=$2;

-- name: FinishWorkflowCase :exec
UPDATE workflow_diagnostics d SET
    attempts=d.attempts+p.attempts+1,
    dependency=p.dependency,
    first_failed_at=least(d.first_failed_at,p.created_at),
    disposition=CASE WHEN d.disposition='PENDING' THEN sqlc.arg(outcome)::text ELSE d.disposition END,
    resolved_at=CASE WHEN d.disposition='PENDING' THEN clock_timestamp() ELSE NULL END
FROM pending_events p
WHERE p.consumer_name=$1 AND p.event_id=$2
  AND (d.consumer_name,d.topic,d.partition,d.offset_no)=(p.consumer_name,p.topic,p.partition,p.offset_no);

-- name: WakeWorkflowDependencies :exec
WITH waiting AS (
    SELECT e.consumer_name,e.event_id FROM pending_events e
    WHERE e.consumer_name=$1 AND e.order_id=$2 AND e.next_attempt_at>$3
    FOR UPDATE SKIP LOCKED
)
UPDATE pending_events p SET next_attempt_at=$3
FROM waiting w WHERE (p.consumer_name,p.event_id)=(w.consumer_name,w.event_id);
