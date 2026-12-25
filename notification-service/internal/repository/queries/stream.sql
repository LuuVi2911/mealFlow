-- name: AdvanceOrderVersion :one
INSERT INTO recipient_order_versions(recipient_id,order_id,last_version) VALUES($1,$2,$3)
ON CONFLICT(recipient_id,order_id) DO UPDATE SET last_version=EXCLUDED.last_version
WHERE recipient_order_versions.last_version<EXCLUDED.last_version RETURNING last_version;

-- name: GetCursorWindow :one
SELECT COALESCE((SELECT last_cursor FROM recipient_cursors c WHERE c.recipient_id=sqlc.arg(recipient_id)),0)::bigint AS high_water,
       COALESCE((SELECT retention_floor FROM recipient_cursors c WHERE c.recipient_id=sqlc.arg(recipient_id)),0)::bigint AS retention_floor,
       COALESCE((SELECT min(cursor) FROM notifications n WHERE n.expired_at IS NULL AND n.recipient_id=sqlc.arg(recipient_id)),0)::bigint AS oldest;

-- name: AdvanceDriverVersion :one
INSERT INTO recipient_driver_versions(recipient_id,last_version) VALUES($1,$2)
ON CONFLICT(recipient_id) DO UPDATE SET last_version=EXCLUDED.last_version
WHERE recipient_driver_versions.last_version<EXCLUDED.last_version RETURNING last_version;
