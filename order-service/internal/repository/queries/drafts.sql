-- name: GetOwnedOrder :one
SELECT * FROM orders WHERE id=sqlc.arg(id) AND customer_id=sqlc.arg(customer_id);

-- name: LockOwnedOrder :one
SELECT * FROM orders WHERE id=sqlc.arg(id) AND customer_id=sqlc.arg(customer_id) FOR UPDATE;

-- name: ListOwnedOrders :many
SELECT * FROM orders WHERE customer_id=sqlc.arg(customer_id)
AND (sqlc.narg(cursor_at)::timestamptz IS NULL OR (created_at,id) < (sqlc.narg(cursor_at)::timestamptz,sqlc.arg(cursor_id)::uuid))
ORDER BY created_at DESC,id DESC LIMIT sqlc.arg(page_size);

-- name: EditDraft :one
UPDATE orders SET restaurant_id=sqlc.narg(restaurant_id),restaurant_note=sqlc.arg(restaurant_note),
current_quote_id=NULL,version=version+1
WHERE id=sqlc.arg(id) AND customer_id=sqlc.arg(customer_id) AND status='DRAFT' AND version=sqlc.arg(expected_version)
RETURNING *;

-- name: ListDraftItems :many
SELECT * FROM draft_items WHERE order_id=$1 ORDER BY line_no;

-- name: ClearDraftItems :exec
DELETE FROM draft_items WHERE order_id=$1;

-- name: InsertDraftItem :exec
INSERT INTO draft_items (order_id,line_no,food_id,quantity,note,option_ids) VALUES ($1,$2,$3,$4,$5,$6);

-- name: GetDraftDelivery :one
SELECT * FROM draft_delivery WHERE order_id=$1;

-- name: ClearDraftDelivery :exec
DELETE FROM draft_delivery WHERE order_id=$1;

-- name: SaveDraftDelivery :exec
INSERT INTO draft_delivery(order_id,method,destination_id,instructions) VALUES ($1,$2,$3,$4)
ON CONFLICT(order_id) DO UPDATE SET method=EXCLUDED.method,destination_id=EXCLUDED.destination_id,instructions=EXCLUDED.instructions;

-- name: LockDueDrafts :many
SELECT * FROM orders WHERE status='DRAFT' AND expires_at <= sqlc.arg(due_at)
ORDER BY expires_at,id LIMIT sqlc.arg(batch_size) FOR UPDATE SKIP LOCKED;

-- name: InsertOutbox :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,event_bytes)
VALUES ($1,$2,$3,$4,$5,$6,$7);

-- name: SetInitialDraftNote :exec
UPDATE orders SET restaurant_note=sqlc.arg(restaurant_note) WHERE id=sqlc.arg(id) AND status='DRAFT' AND version=1;
