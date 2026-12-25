-- name: DueCase :one
SELECT * FROM notification_diagnostics WHERE disposition='PENDING' AND next_attempt_at<=statement_timestamp()
ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: UpdateCase :execrows
UPDATE notification_diagnostics SET disposition=$4,reason=$5,attempts=$6,next_attempt_at=$7,
 last_failure=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN last_failure ELSE clock_timestamp() END,
 resolved_at=CASE WHEN $4 IN ('APPLIED','SATISFIED') THEN clock_timestamp() END
WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND disposition='PENDING';
