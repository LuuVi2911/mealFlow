-- name: DatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: ClaimReceipt :one
INSERT INTO processed_events(event_id,fingerprint) VALUES($1,$2) ON CONFLICT(event_id) DO NOTHING RETURNING *;

-- name: GetReceipt :one
SELECT * FROM processed_events WHERE event_id=$1;

-- name: InsertDiagnostic :exec
INSERT INTO notification_diagnostics(topic,partition,offset_no,event_id,order_id,reason,event_key,event_bytes,event_headers,broker_timestamp,correlation_id,disposition,next_attempt_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(topic,partition,offset_no) DO NOTHING;

-- name: AllocateCursor :one
INSERT INTO recipient_cursors(recipient_id,last_cursor) VALUES($1,1)
ON CONFLICT(recipient_id) DO UPDATE SET last_cursor=recipient_cursors.last_cursor+1 RETURNING last_cursor;

-- name: InsertNotification :one
INSERT INTO notifications(id,source_event_id,recipient_id,channel,cursor,order_id,source_type,correlation_id,payload,created_at,order_version,stream_visible,driver_version)
VALUES($1,$2,$3,'IN_APP',$4,$5,$6,$7,$8,$9,sqlc.narg(order_version),sqlc.arg(stream_visible),sqlc.narg(driver_version)) RETURNING *;

-- name: InsertDeliveryJob :exec
INSERT INTO notification_deliveries(id,notification_id,status,next_attempt_at,created_at) VALUES($1,$2,'PENDING',$3,$3);

-- name: InsertOutbox :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,order_id,aggregate_version,ordinal,event_bytes,created_at)
VALUES($1,'mealflow.notification.events.v1',$2,$3,$4,$5,0,$6,$7);

-- name: ListNotifications :many
SELECT * FROM notifications WHERE expired_at IS NULL AND recipient_id=sqlc.arg(recipient_id) AND cursor>sqlc.arg(after_cursor)
ORDER BY cursor LIMIT sqlc.arg(page_size);

-- name: LockNotification :one
SELECT * FROM notifications WHERE expired_at IS NULL AND id=sqlc.arg(id) AND recipient_id=sqlc.arg(recipient_id) FOR UPDATE;

-- name: MarkRead :one
UPDATE notifications SET read_at=sqlc.arg(read_at)
WHERE id=sqlc.arg(id) AND recipient_id=sqlc.arg(recipient_id) AND read_at IS NULL RETURNING *;
