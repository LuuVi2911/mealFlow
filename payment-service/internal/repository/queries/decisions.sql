-- name: DatabaseClock :one
SELECT clock_timestamp()::timestamptz AS at;

-- name: ClaimReceipt :one
INSERT INTO processed_events(event_id,fingerprint) VALUES ($1,$2)
ON CONFLICT(event_id) DO NOTHING RETURNING *;

-- name: GetReceipt :one
SELECT * FROM processed_events WHERE event_id=$1;

-- name: ClaimPayment :one
INSERT INTO payments(id,order_id,attempt_id,correlation_id,created_at)
VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING RETURNING *;

-- name: FindPaymentIdentities :many
SELECT * FROM payments WHERE order_id=sqlc.arg(order_id) OR attempt_id=sqlc.arg(attempt_id) ORDER BY id;

-- name: GetPaymentAttempt :one
SELECT * FROM payment_attempts WHERE payment_id=$1;

-- name: InsertPaymentAttempt :exec
INSERT INTO payment_attempts(id,payment_id,amount_minor,currency,decision,result_code,request_event_id,outcome_event_id,decided_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9);

-- name: InsertOutbox :exec
INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,order_id,aggregate_version,ordinal,event_bytes)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8);

-- name: InsertDiagnostic :exec
INSERT INTO payment_diagnostics(topic,partition,offset_no,event_id,order_id,reason,event_key,event_bytes,event_headers,broker_timestamp,correlation_id,disposition,next_attempt_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(topic,partition,offset_no) DO NOTHING;
