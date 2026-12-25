-- name: DatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: SeedDriver :exec
INSERT INTO drivers(id) VALUES($1) ON CONFLICT(id) DO NOTHING;

-- name: SeedAvailability :exec
INSERT INTO driver_availability(driver_id,zone_id,status,version,updated_at) VALUES($1,$2,'OFFLINE',1,$3)
ON CONFLICT(driver_id) DO NOTHING;

-- name: LockAvailability :one
SELECT * FROM driver_availability WHERE driver_id=$1 FOR UPDATE;

-- name: SetAvailability :one
UPDATE driver_availability SET status=sqlc.arg(status),version=version+1,available_since=sqlc.narg(available_since),updated_at=sqlc.arg(updated_at)
WHERE driver_id=sqlc.arg(driver_id) AND version=sqlc.arg(expected_version) AND status IN ('OFFLINE','AVAILABLE') RETURNING *;

-- name: ClaimReceipt :one
INSERT INTO processed_events(event_id,fingerprint) VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING RETURNING *;

-- name: GetReceipt :one
SELECT * FROM processed_events WHERE event_id=$1;

-- name: ClaimDelivery :one
INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,next_match_at)
VALUES($1,$2,$3,$4,$5,$6,$7,'WAITING_FOR_DRIVER',1,$8,$9,$10,$11,$12,$8) ON CONFLICT DO NOTHING RETURNING *;

-- name: FindDeliveryIdentities :many
SELECT * FROM deliveries WHERE order_id=sqlc.arg(order_id) OR delivery_ref=sqlc.arg(delivery_ref) ORDER BY id;

-- name: InsertDeliveryHistory :exec
INSERT INTO delivery_status_history(delivery_id,version,status,cause_event_id,reason,occurred_at) VALUES($1,$2,$3,$4,$5,$6);

-- name: InsertDiagnostic :exec
INSERT INTO delivery_diagnostics(topic,partition,offset_no,event_id,order_id,reason,event_key,event_bytes,event_headers,broker_timestamp,correlation_id,disposition,next_attempt_at,dependency)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT(topic,partition,offset_no) DO NOTHING;

-- name: InsertDriverStatus :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_kind,aggregate_version,ordinal,event_bytes,created_at)
VALUES($1,'mealflow.delivery.events.v1',$2,$3,'driver',$4,0,$5,$6);
