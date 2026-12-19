-- name: LockDueJob :one
SELECT * FROM notification_deliveries
WHERE (status='PENDING' AND next_attempt_at<=sqlc.arg(now_at)) OR (status='LEASED' AND lease_until<=sqlc.arg(now_at))
ORDER BY CASE WHEN status='LEASED' THEN lease_until ELSE next_attempt_at END,id
LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: LeaseJob :one
UPDATE notification_deliveries SET status='LEASED',lease_token=sqlc.arg(lease_token),lease_until=sqlc.arg(lease_until)
WHERE id=sqlc.arg(id) RETURNING *;

-- name: LockJob :one
SELECT * FROM notification_deliveries WHERE id=$1 FOR UPDATE;

-- name: GetNotification :one
SELECT * FROM notifications WHERE id=$1;

-- name: GetSendReceipt :one
SELECT * FROM simulated_send_receipts WHERE delivery_id=$1;

-- name: InsertSendReceipt :exec
INSERT INTO simulated_send_receipts(delivery_id,sent_at) VALUES($1,$2) ON CONFLICT(delivery_id) DO NOTHING;

-- name: RecordAttempt :execrows
UPDATE notification_deliveries SET attempts=attempts+1,attempted_lease_token=sqlc.arg(lease_token),last_result=sqlc.arg(last_result)
WHERE id=sqlc.arg(id) AND status='LEASED' AND lease_token=sqlc.arg(lease_token)
AND attempted_lease_token IS DISTINCT FROM sqlc.arg(lease_token);

-- name: RetryJob :execrows
UPDATE notification_deliveries SET status='PENDING',next_attempt_at=sqlc.arg(next_attempt_at),lease_until=NULL,lease_token=NULL
WHERE id=sqlc.arg(id) AND status='LEASED' AND lease_token=sqlc.arg(lease_token);

-- name: FinishJob :execrows
UPDATE notification_deliveries SET status=sqlc.arg(status),last_result=sqlc.arg(last_result),terminal_at=sqlc.arg(terminal_at),lease_until=NULL,lease_token=NULL
WHERE id=sqlc.arg(id) AND status='LEASED' AND lease_token=sqlc.arg(lease_token);
