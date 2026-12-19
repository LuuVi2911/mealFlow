-- name: LockOwnedTicket :one
SELECT t.* FROM restaurant_orders t JOIN restaurants r ON r.id=t.restaurant_id
WHERE t.order_id=sqlc.arg(order_id) AND t.restaurant_id=sqlc.arg(restaurant_id)
AND t.owner_user_id=sqlc.arg(owner_id) AND r.owner_user_id=sqlc.arg(owner_id) FOR UPDATE OF t;

-- name: LockTicketByOrder :one
SELECT * FROM restaurant_orders WHERE order_id=$1 FOR UPDATE;

-- name: ListOwnedTickets :many
SELECT t.* FROM restaurant_orders t JOIN restaurants r ON r.id=t.restaurant_id
WHERE t.restaurant_id=sqlc.arg(restaurant_id) AND t.owner_user_id=sqlc.arg(owner_id) AND r.owner_user_id=sqlc.arg(owner_id)
AND (sqlc.arg(cursor_id)::uuid = '00000000-0000-0000-0000-000000000000'::uuid OR
     (t.created_at,t.id) > (SELECT c.created_at,c.id FROM restaurant_orders c
       WHERE c.id=sqlc.arg(cursor_id) AND c.restaurant_id=t.restaurant_id AND c.owner_user_id=t.owner_user_id))
ORDER BY t.created_at,t.id LIMIT sqlc.arg(page_size);

-- name: ListTicketItems :many
SELECT * FROM restaurant_order_items WHERE ticket_id=ANY(sqlc.arg(ticket_ids)::uuid[]) ORDER BY ticket_id,line_no;

-- name: LockDueTickets :many
SELECT * FROM restaurant_orders WHERE status='PENDING' AND response_deadline<=sqlc.arg(due_at)::timestamptz
ORDER BY response_deadline,id LIMIT 32 FOR UPDATE SKIP LOCKED;

-- name: UpdateTicketState :one
UPDATE restaurant_orders SET status=sqlc.arg(status),version=version+1,reason=sqlc.arg(reason),previous_status=sqlc.narg(previous_status),prepared_loss=sqlc.arg(prepared_loss)
WHERE id=sqlc.arg(id) AND status=sqlc.arg(expected_status) AND version=sqlc.arg(expected_version) RETURNING *;

-- name: GetKitchenCommandResult :one
SELECT * FROM kitchen_command_results WHERE actor_id=$1 AND idempotency_key=$2;

-- name: InsertKitchenCommandResult :one
INSERT INTO kitchen_command_results(actor_id,idempotency_key,ticket_id,fingerprint,response_status,response_bytes)
VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(actor_id,idempotency_key) DO NOTHING RETURNING *;
