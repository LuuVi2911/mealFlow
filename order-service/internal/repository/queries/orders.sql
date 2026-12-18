-- name: DatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: CreateOrder :one
INSERT INTO orders (id, customer_id, restaurant_id, status, version, created_at, expires_at, correlation_id)
VALUES ($1, $2, $3, 'DRAFT', 1, $4, $5, $6)
RETURNING *;

-- name: GetOrder :one
SELECT * FROM orders WHERE id = $1;

-- name: LockOrder :one
SELECT * FROM orders WHERE id = $1 FOR UPDATE;

-- name: UpdateOrderState :one
UPDATE orders
SET status = sqlc.arg(status),
    version = sqlc.arg(version),
    payment_attempt_id = sqlc.narg(payment_attempt_id),
    ticket_id = sqlc.narg(ticket_id),
    delivery_id = sqlc.narg(delivery_id),
    assignment_id = sqlc.narg(assignment_id),
    kitchen_status = sqlc.narg(kitchen_status),
    delivery_status = sqlc.narg(delivery_status),
    kitchen_cancellation_pending = sqlc.arg(kitchen_cancellation_pending),
    review_required = sqlc.arg(review_required)
WHERE id = sqlc.arg(id) AND version = sqlc.arg(expected_version)
  AND (sqlc.arg(status)::text <> 'PAYMENT_PENDING' OR
       (status = 'DRAFT' AND expires_at > sqlc.arg(transition_at)::timestamptz))
RETURNING *;

-- name: InsertHistory :exec
INSERT INTO order_history (order_id, version, order_status, kitchen_status, delivery_status, cause, cause_event_id, reason, occurred_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9);

-- name: OrderHistory :many
SELECT * FROM order_history WHERE order_id = $1 ORDER BY version;

-- name: InsertPickupGrant :exec
INSERT INTO pickup_grants (id, order_id, delivery_id, assignment_id, order_version, authorized_at)
VALUES ($1,$2,$3,$4,$5,$6);

-- name: OrderPickupGrants :many
SELECT * FROM pickup_grants WHERE order_id = $1 ORDER BY order_version;
