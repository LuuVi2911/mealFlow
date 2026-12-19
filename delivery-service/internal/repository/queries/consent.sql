-- name: GetAvailability :one
SELECT * FROM driver_availability WHERE driver_id=$1;

-- name: GetOffer :one
SELECT * FROM delivery_offers WHERE id=$1;

-- name: LockDelivery :one
SELECT * FROM deliveries WHERE id=$1 FOR UPDATE;

-- name: LockOffer :one
SELECT * FROM delivery_offers WHERE id=$1 FOR UPDATE;

-- name: ListLiveOffers :many
SELECT o.id AS offer_id,o.driver_id,d.pickup_zone,d.destination_zone,o.expires_at
FROM delivery_offers o JOIN deliveries d ON d.id=o.delivery_id
JOIN driver_availability a ON a.driver_id=o.driver_id AND a.current_offer_id=o.id
WHERE o.driver_id=sqlc.arg(driver_id) AND o.status='PENDING' AND d.status='WAITING_FOR_DRIVER' AND a.status='OFFERED'
  AND o.expires_at>sqlc.arg(now_at) AND d.dispatch_deadline>sqlc.arg(now_at)
ORDER BY o.reserved_at,o.id;

-- name: ChangeOfferStatus :execrows
UPDATE delivery_offers SET status=sqlc.arg(status),version=version+1 WHERE id=sqlc.arg(offer_id) AND status='PENDING';

-- name: CloseReservation :one
UPDATE driver_availability SET status=sqlc.arg(status),version=version+1,current_offer_id=NULL,available_since=sqlc.narg(available_since),updated_at=sqlc.arg(updated_at)
WHERE driver_id=sqlc.arg(driver_id) AND current_offer_id=sqlc.arg(offer_id) AND status='OFFERED' RETURNING *;

-- name: InsertAssignment :one
INSERT INTO assignments(id,delivery_id,driver_id,offer_id,accepted_at) VALUES($1,$2,$3,$4,$5) RETURNING *;

-- name: TransitionDelivery :one
UPDATE deliveries SET status=sqlc.arg(status),version=version+1 WHERE id=sqlc.arg(delivery_id) AND status=sqlc.arg(expected_status) AND version=sqlc.arg(expected_version) RETURNING *;

-- name: GetOfferEventID :one
SELECT event_id FROM outbox_events WHERE aggregate_kind='offer' AND aggregate_id=$1 AND aggregate_version=1 AND ordinal=0;

-- name: InsertDeliveryEvent :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_kind,order_id,aggregate_version,ordinal,event_bytes,created_at)
VALUES($1,'mealflow.delivery.events.v1',$2,$3,'delivery',$4,$5,0,$6,$7);

-- name: GetCommandResult :one
SELECT * FROM command_results WHERE actor_id=$1 AND idempotency_key=$2;

-- name: InsertCommandResult :exec
INSERT INTO command_results(actor_id,idempotency_key,target_kind,target_id,action,response_bytes) VALUES($1,$2,$3,$4,$5,$6);

-- name: LockDueWaitingDelivery :one
SELECT d.* FROM deliveries d WHERE d.status='WAITING_FOR_DRIVER' AND (d.dispatch_deadline<=sqlc.arg(now_at) OR EXISTS(SELECT 1 FROM delivery_offers o WHERE o.delivery_id=d.id AND o.status='PENDING' AND o.expires_at<=sqlc.arg(now_at)))
ORDER BY d.dispatch_deadline,d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED;

-- name: GetPendingOffer :one
SELECT * FROM delivery_offers WHERE delivery_id=$1 AND status='PENDING';
