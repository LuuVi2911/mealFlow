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
