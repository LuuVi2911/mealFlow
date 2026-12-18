-- name: GetOrderSnapshot :one
SELECT * FROM order_snapshots WHERE order_id=$1;

-- name: ListOrderItems :many
SELECT * FROM order_items WHERE order_id=$1 ORDER BY line_no;
