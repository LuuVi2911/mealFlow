-- name: LockDueDelivery :one
SELECT d.* FROM deliveries AS d
WHERE d.status='WAITING_FOR_DRIVER'
  AND d.next_match_at<=sqlc.arg(now_at) AND d.dispatch_deadline>sqlc.arg(now_at)
  AND NOT EXISTS (SELECT 1 FROM delivery_offers o WHERE o.delivery_id=d.id AND o.status='PENDING')
ORDER BY d.next_match_at,d.id
LIMIT 1 FOR UPDATE OF d SKIP LOCKED;

-- name: LockEligibleDriver :one
SELECT a.* FROM driver_availability AS a
WHERE a.status='AVAILABLE' AND a.zone_id=sqlc.arg(zone_id)
  AND NOT EXISTS (SELECT 1 FROM delivery_offers o WHERE o.delivery_id=sqlc.arg(delivery_id) AND o.round_no=sqlc.arg(round_no) AND o.driver_id=a.driver_id)
ORDER BY a.available_since,a.driver_id
LIMIT 1 FOR UPDATE OF a SKIP LOCKED;

-- name: HasUntriedCandidate :one
SELECT EXISTS (SELECT 1 FROM driver_availability AS a
WHERE a.status='AVAILABLE' AND a.zone_id=sqlc.arg(zone_id)
  AND NOT EXISTS (SELECT 1 FROM delivery_offers o WHERE o.delivery_id=sqlc.arg(delivery_id) AND o.round_no=sqlc.arg(round_no) AND o.driver_id=a.driver_id)) AS eligible;

-- name: HasRoundOffers :one
SELECT EXISTS (SELECT 1 FROM delivery_offers WHERE delivery_id=$1 AND round_no=$2) AS attempted;

-- name: ScheduleMatch :exec
UPDATE deliveries SET next_match_at=sqlc.arg(next_match_at),round_no=sqlc.arg(round_no)
WHERE id=sqlc.arg(delivery_id);

-- name: InsertOffer :one
INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at)
VALUES($1,$2,$3,$4,'PENDING',1,$5,$6) RETURNING *;

-- name: ReserveDriver :one
UPDATE driver_availability SET status='OFFERED',current_offer_id=sqlc.arg(offer_id),version=version+1,updated_at=sqlc.arg(updated_at)
WHERE driver_id=sqlc.arg(driver_id) AND status='AVAILABLE' AND current_offer_id IS NULL RETURNING *;

-- name: InsertOfferEvent :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_kind,order_id,aggregate_version,ordinal,event_bytes,created_at)
VALUES($1,'mealflow.delivery.events.v1',$2,$3,'offer',$4,$5,0,$6,$7);

-- name: HasPendingOffer :one
SELECT EXISTS(SELECT 1 FROM delivery_offers WHERE delivery_id=$1 AND status='PENDING') AS pending;
