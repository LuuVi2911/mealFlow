-- name: DueCase :one
SELECT * FROM kitchen_diagnostics WHERE disposition='PENDING' AND next_attempt_at<=statement_timestamp()
ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: UpdateCase :execrows
UPDATE kitchen_diagnostics SET disposition=$4,reason=$5,attempts=$6,next_attempt_at=$7,
 last_failure=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN last_failure ELSE clock_timestamp() END,
 resolved_at=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN clock_timestamp() END
WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND disposition='PENDING';

-- name: WakeCancellations :exec
WITH waiting AS (
 SELECT topic,partition,offset_no FROM kitchen_diagnostics c
 WHERE disposition='PENDING' AND dependency='TICKET_NOT_FOUND' AND c.order_id=$1
 FOR UPDATE SKIP LOCKED
)
UPDATE kitchen_diagnostics d SET next_attempt_at=clock_timestamp()
FROM waiting w WHERE (d.topic,d.partition,d.offset_no)=(w.topic,w.partition,w.offset_no);
-- name: KitchenRecoveryCases :many
SELECT order_id, disposition, fingerprint FROM kitchen_diagnostics
WHERE event_id=$1 AND disposition IN ('PENDING','QUARANTINED');

-- name: TicketOutcomes :many
SELECT event_bytes FROM outbox_events
WHERE aggregate_kind='ticket' AND aggregate_id=$1
ORDER BY aggregate_version,ordinal;
