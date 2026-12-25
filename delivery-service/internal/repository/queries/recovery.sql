-- name: DueCase :one
SELECT * FROM delivery_diagnostics WHERE disposition='PENDING' AND next_attempt_at<=statement_timestamp()
ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: UpdateCase :execrows
UPDATE delivery_diagnostics SET disposition=$4,reason=$5,attempts=$6,next_attempt_at=$7,
 last_failure=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN last_failure ELSE clock_timestamp() END,
 resolved_at=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN clock_timestamp() END
WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND disposition='PENDING';

-- name: WakePickupGrants :exec
WITH waiting AS (
 SELECT topic,partition,offset_no FROM delivery_diagnostics c
 WHERE disposition='PENDING' AND dependency='ASSIGNMENT_NOT_FOUND' AND c.order_id=$1
 FOR UPDATE SKIP LOCKED
)
UPDATE delivery_diagnostics d SET next_attempt_at=clock_timestamp()
FROM waiting w WHERE (d.topic,d.partition,d.offset_no)=(w.topic,w.partition,w.offset_no);
