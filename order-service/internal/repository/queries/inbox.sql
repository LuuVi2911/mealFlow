-- name: ClaimReceipt :one
INSERT INTO processed_events (consumer_name,event_id) VALUES ($1,$2)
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
INSERT INTO workflow_diagnostics(consumer_name,topic,partition,offset_no,event_id,order_id,event_key,event_bytes,event_headers,broker_timestamp,reason)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT (consumer_name,topic,partition,offset_no) DO NOTHING;
