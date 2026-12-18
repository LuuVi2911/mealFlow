-- name: GetCommandResult :one
SELECT * FROM command_results WHERE actor_id=$1 AND operation=$2 AND idempotency_key=$3;

-- name: GetOwnedQuote :one
SELECT * FROM order_quotes WHERE id=sqlc.arg(quote_id) AND order_id=sqlc.arg(order_id) AND customer_id=sqlc.arg(customer_id);

-- name: InsertCommandResult :one
INSERT INTO command_results(actor_id,operation,idempotency_key,order_id,fingerprint,response_status,response_bytes)
VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT(actor_id,operation,idempotency_key) DO NOTHING RETURNING *;

-- name: InsertOrderSnapshot :exec
INSERT INTO order_snapshots(order_id,quote_id,restaurant_id,restaurant_note,delivery_method,destination_id,delivery_instructions,delivery_ref,pickup_id,pickup_zone,destination_zone,menu_version,route_version,menu_terms,route_terms,estimated_minutes,currency,subtotal_minor,delivery_fee_minor,total_minor,terms_fingerprint,accepted_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22);

-- name: InsertOrderItem :exec
INSERT INTO order_items(order_id,line_no,food_id,name,quantity,unit_price_minor,options,note)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8);
