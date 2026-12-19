-- name: GetOutcomeByOrder :one
SELECT o.event_bytes FROM payments p
JOIN payment_attempts a ON a.payment_id=p.id
JOIN outbox_events o ON o.event_id=a.outcome_event_id
WHERE p.order_id=$1;
