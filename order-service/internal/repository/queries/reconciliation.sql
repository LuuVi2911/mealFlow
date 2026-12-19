-- name: EnsurePaymentReconciliations :exec
INSERT INTO payment_reconciliations(order_id,attempt_id,next_attempt_at)
SELECT o.id,o.payment_attempt_id,sqlc.arg(now_at)::timestamptz
FROM orders o JOIN order_snapshots s ON s.order_id=o.id
WHERE o.status='PAYMENT_PENDING' AND o.payment_attempt_id IS NOT NULL AND s.accepted_at <= sqlc.arg(eligible_at)::timestamptz
AND NOT EXISTS (SELECT 1 FROM payment_reconciliations r WHERE r.order_id=o.id)
ORDER BY s.accepted_at,o.id LIMIT 32
ON CONFLICT(order_id) DO NOTHING;

-- name: LockDuePaymentReconciliation :one
SELECT r.* FROM payment_reconciliations r JOIN orders o ON o.id=r.order_id
WHERE o.status='PAYMENT_PENDING' AND o.payment_attempt_id=r.attempt_id
AND r.escalated_at IS NULL AND r.resolved_at IS NULL AND r.next_attempt_at<=sqlc.arg(now_at)::timestamptz
AND (r.lease_until IS NULL OR r.lease_until<=sqlc.arg(now_at)::timestamptz)
ORDER BY r.next_attempt_at,r.order_id LIMIT 1 FOR UPDATE OF o SKIP LOCKED;

-- name: LeasePaymentReconciliation :one
UPDATE payment_reconciliations SET lease_token=sqlc.arg(lease_token),lease_until=sqlc.arg(lease_until)
WHERE order_id=sqlc.arg(order_id) AND escalated_at IS NULL AND resolved_at IS NULL
AND next_attempt_at<=sqlc.arg(now_at)::timestamptz
AND (lease_until IS NULL OR lease_until<=sqlc.arg(now_at)::timestamptz) RETURNING *;

-- name: GetPaymentReconciliation :one
SELECT * FROM payment_reconciliations WHERE order_id=$1;

-- name: FinishPaymentReconciliation :exec
UPDATE payment_reconciliations SET attempts=sqlc.arg(attempts),next_attempt_at=sqlc.arg(next_attempt_at),last_error=sqlc.arg(last_error),
last_outcome_bytes=COALESCE(sqlc.narg(last_outcome_bytes),last_outcome_bytes),escalated_at=sqlc.narg(escalated_at),resolved_at=sqlc.narg(resolved_at),lease_token=NULL,lease_until=NULL
WHERE order_id=sqlc.arg(order_id) AND lease_token=sqlc.arg(lease_token);

-- name: GetOriginalPaymentRequest :one
SELECT e.event_id,e.event_bytes FROM outbox_events e JOIN order_history h ON h.order_id=e.aggregate_id AND h.version=e.aggregate_version
WHERE e.aggregate_id=$1 AND h.cause='checkout' AND e.ordinal=0;

-- name: RequeueOriginalPaymentRequest :exec
UPDATE outbox_events SET published_at=NULL WHERE event_id=$1 AND published_at IS NOT NULL;
