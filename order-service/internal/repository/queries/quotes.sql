-- name: InsertOrderQuote :exec
INSERT INTO order_quotes(id,order_id,customer_id,restaurant_id,draft_version,menu_version,route_version,menu_terms,route_terms,pickup_id,destination_id,pickup_zone,destination_zone,estimated_minutes,subtotal_minor,delivery_fee_minor,total_minor,currency,created_at,valid_until,terms_fingerprint)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21);

-- name: SetCurrentQuote :one
UPDATE orders SET current_quote_id=sqlc.arg(quote_id)
WHERE id=sqlc.arg(id) AND customer_id=sqlc.arg(customer_id) AND status='DRAFT' AND version=sqlc.arg(expected_version)
RETURNING *;
