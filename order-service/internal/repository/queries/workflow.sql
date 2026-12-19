-- name: GetOrderSnapshot :one
SELECT * FROM order_snapshots WHERE order_id=$1;

-- name: ListOrderItems :many
SELECT * FROM order_items WHERE order_id=$1 ORDER BY line_no;

-- name: GetFrozenDeliveryDetails :one
SELECT order_id,delivery_ref,destination_id,delivery_instructions FROM order_snapshots
WHERE order_id=sqlc.arg(order_id) AND delivery_ref=sqlc.arg(delivery_ref);
