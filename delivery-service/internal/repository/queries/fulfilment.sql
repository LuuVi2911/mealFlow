-- name: GetAssignmentByDelivery :one
SELECT * FROM assignments WHERE delivery_id=$1;

-- name: LockAssignment :one
SELECT * FROM assignments WHERE id=$1 FOR UPDATE;

-- name: GetActiveDriverAssignment :one
SELECT s.id AS assignment_id,s.driver_id,d.id AS delivery_id,d.order_id,d.delivery_ref,d.pickup_id,d.pickup_zone,d.destination_zone,d.status,d.version,
EXISTS(SELECT 1 FROM pickup_permissions p WHERE p.assignment_id=s.id AND p.revoked_at IS NULL) AS pickup_authorized
FROM assignments s JOIN deliveries d ON d.id=s.delivery_id JOIN driver_availability a ON a.driver_id=s.driver_id
WHERE s.driver_id=$1 AND s.released_at IS NULL AND a.status='BUSY' AND d.status IN ('DRIVER_ASSIGNED','PICKED_UP','DELIVERING');

-- name: GetPickupPermission :one
SELECT * FROM pickup_permissions WHERE assignment_id=$1;

-- name: InsertPickupPermission :exec
INSERT INTO pickup_permissions(assignment_id,grant_event_id,granted_at) VALUES($1,$2,$3) ON CONFLICT(assignment_id) DO NOTHING;

-- name: RevokePickupPermission :exec
UPDATE pickup_permissions SET revoked_at=sqlc.arg(revoked_at) WHERE assignment_id=sqlc.arg(assignment_id) AND revoked_at IS NULL;

-- name: ReleaseAssignment :execrows
UPDATE assignments SET released_at=sqlc.arg(released_at) WHERE id=sqlc.arg(assignment_id) AND released_at IS NULL;

-- name: ReleaseAssignedDriver :one
UPDATE driver_availability SET status='AVAILABLE',version=version+1,available_since=sqlc.arg(now_at),updated_at=sqlc.arg(now_at)
WHERE driver_id=sqlc.arg(driver_id) AND status='BUSY' AND current_offer_id IS NULL RETURNING *;

-- name: InsertReview :exec
INSERT INTO review_entries(assignment_id,delivery_id,stage,reason,created_at) VALUES($1,$2,$3,$4,$5);

-- name: InsertFulfilmentCommand :exec
INSERT INTO command_results(actor_id,idempotency_key,target_kind,target_id,action,response_bytes,request_reason) VALUES($1,$2,'delivery',$3,$4,$5,$6);

-- name: GetDeliveryEventID :one
SELECT event_id FROM outbox_events WHERE aggregate_kind='delivery' AND aggregate_id=$1 AND aggregate_version=$2 AND ordinal=0;

-- name: LockStalledDelivery :one
SELECT d.* FROM deliveries d JOIN assignments s ON s.delivery_id=d.id
WHERE d.status='DRIVER_ASSIGNED' AND s.released_at IS NULL AND s.accepted_at<=sqlc.arg(cutoff)
AND NOT EXISTS(SELECT 1 FROM stall_alerts a WHERE a.assignment_id=s.id)
ORDER BY s.accepted_at,s.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED;

-- name: InsertStallAlert :execrows
INSERT INTO stall_alerts(assignment_id,alerted_at) VALUES($1,$2) ON CONFLICT(assignment_id) DO NOTHING;
