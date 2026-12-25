-- name: KitchenDatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: ClaimKitchenReceipt :one
INSERT INTO processed_events(event_id,fingerprint) VALUES ($1,$2)
ON CONFLICT(event_id) DO NOTHING RETURNING *;

-- name: GetKitchenReceipt :one
SELECT * FROM processed_events WHERE event_id=$1;

-- name: GetRestaurantOwner :one
SELECT owner_user_id FROM restaurants WHERE id=$1;

-- name: ClaimTicket :one
INSERT INTO restaurant_orders(id,order_id,restaurant_id,owner_user_id,status,version,restaurant_note,created_at,response_deadline,correlation_id,request_event_id,terms_fingerprint)
VALUES ($1,$2,$3,$4,'PENDING',1,$5,$6,$7,$8,$9,$10) ON CONFLICT(order_id) DO NOTHING RETURNING *;

-- name: GetTicketByOrder :one
SELECT * FROM restaurant_orders WHERE order_id=$1;

-- name: InsertTicketItem :exec
INSERT INTO restaurant_order_items(ticket_id,line_no,food_id,name,quantity,options,note)
VALUES ($1,$2,$3,$4,$5,$6,$7);

-- name: InsertKitchenDiagnostic :exec
INSERT INTO kitchen_diagnostics(topic,partition,offset_no,event_id,order_id,reason,event_key,event_bytes,event_headers,broker_timestamp,correlation_id,disposition,next_attempt_at,dependency)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT(topic,partition,offset_no) DO NOTHING;
