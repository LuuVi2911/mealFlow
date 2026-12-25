-- name: OpenSagaStep :exec
INSERT INTO order_saga(order_id,step,request_event_id,next_check_at)
VALUES ($1,$2,$3,$4);

-- name: ResolveSagaStep :exec
UPDATE order_saga SET state='RESOLVED',resolution_event_id=$3,lease_token=NULL,lease_until=NULL
WHERE order_id=$1 AND step=$2 AND state IN ('WAITING','ESCALATED');

-- name: EndFailedSagaSteps :exec
UPDATE order_saga SET state='RESOLVED',resolution_event_id=$2,lease_token=NULL,lease_until=NULL
WHERE order_id=$1 AND step IN ('DISPATCH','PICKUP','PREPARATION','READINESS') AND state IN ('WAITING','ESCALATED');

-- name: OpenKitchenStages :exec
INSERT INTO order_saga(order_id,step,request_event_id,next_check_at)
SELECT order_id,phase,request_event_id,$2 FROM order_saga
CROSS JOIN (VALUES ('PREPARATION'),('READINESS')) stages(phase)
WHERE order_saga.order_id=$1 AND step='TICKET';

-- name: ClaimSagaStep :one
WITH due AS (
    SELECT s.order_id,s.step,s.request_event_id FROM order_saga s
    JOIN outbox_events e ON e.event_id=s.request_event_id AND e.aggregate_id=s.order_id
    WHERE s.state='WAITING' AND s.next_check_at<=sqlc.arg(now_at)::timestamptz
      AND (s.lease_until IS NULL OR s.lease_until<=sqlc.arg(now_at)::timestamptz)
      AND e.published_at IS NOT NULL
      AND NOT EXISTS (SELECT FROM pending_events p WHERE p.consumer_name=sqlc.arg(consumer_name) AND p.order_id=s.order_id)
    ORDER BY s.next_check_at,s.order_id,s.step LIMIT 1 FOR UPDATE OF s SKIP LOCKED
)
UPDATE order_saga s SET lease_token=sqlc.arg(lease_token),lease_until=sqlc.arg(lease_until)
FROM due WHERE (s.order_id,s.step,s.request_event_id)=(due.order_id,due.step,due.request_event_id)
RETURNING s.*;

-- name: LockSagaStep :one
SELECT * FROM order_saga WHERE order_id=$1 AND step=$2 AND request_event_id=$3 AND state='WAITING'
FOR UPDATE;

-- name: FinishSagaCheck :exec
UPDATE order_saga SET state=$4,attempts=$5,next_check_at=$6,lease_token=NULL,lease_until=NULL
WHERE order_id=$1 AND step=$2 AND request_event_id=$3 AND state='WAITING' AND lease_token=$7;

-- name: GetSagaRequest :one
SELECT event_bytes,published_at FROM outbox_events WHERE event_id=$1 AND aggregate_id=$2;

-- name: RepublishSagaRequest :exec
UPDATE outbox_events SET published_at=NULL WHERE event_id=$1 AND aggregate_id=$2 AND published_at IS NOT NULL;
