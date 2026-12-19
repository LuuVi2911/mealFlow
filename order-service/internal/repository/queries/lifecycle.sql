-- name: GetWorkflowFact :one
SELECT * FROM order_workflow_facts WHERE order_id=$1 AND source_kind=$2 AND source_version=$3;

-- name: LatestWorkflowVersion :one
SELECT COALESCE(max(source_version),1)::bigint FROM order_workflow_facts WHERE order_id=$1 AND source_kind=$2;

-- name: InsertWorkflowFact :exec
INSERT INTO order_workflow_facts(order_id,source_kind,source_version,aggregate_id,event_type,event_id,fingerprint,driver_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8);

-- name: GetWorkflowOutbox :one
SELECT event_id,event_bytes FROM outbox_events WHERE aggregate_id=sqlc.arg(aggregate_id) AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'=sqlc.arg(event_type)::text;

-- name: GetDeliveryOfferLink :one
SELECT * FROM order_delivery_offer_links WHERE event_id=$1;

-- name: GetDeliveryOfferIdentity :one
SELECT * FROM order_delivery_offer_links WHERE offer_id=$1;

-- name: InsertDeliveryOfferLink :exec
INSERT INTO order_delivery_offer_links(event_id,order_id,offer_id,driver_id,request_event_id,pickup_zone,destination_zone,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8);

-- name: InsertOrderReview :exec
INSERT INTO order_reviews(order_id,delivery_id,assignment_id,stage,reason,event_id,recorded_at) VALUES($1,$2,$3,$4,$5,$6,$7);

-- name: LockStalledKitchen :one
SELECT o.* FROM orders o
WHERE o.status='CONFIRMED' AND o.kitchen_status IN ('ACCEPTED','PREPARING')
AND EXISTS (SELECT 1 FROM order_history h WHERE h.order_id=o.id AND h.cause=CASE o.kitchen_status WHEN 'ACCEPTED' THEN 'restaurant.order-accepted' ELSE 'restaurant.preparation-started' END AND h.occurred_at<=sqlc.arg(cutoff))
AND NOT EXISTS (SELECT 1 FROM kitchen_stall_alerts a WHERE a.order_id=o.id AND a.kitchen_status=o.kitchen_status)
ORDER BY o.created_at,o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED;

-- name: InsertKitchenStallAlert :execrows
INSERT INTO kitchen_stall_alerts(order_id,kitchen_status,alerted_at) VALUES($1,$2,$3) ON CONFLICT DO NOTHING;
