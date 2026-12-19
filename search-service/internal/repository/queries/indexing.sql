-- name: LockDueIndexingJob :one
SELECT * FROM indexing_jobs
WHERE (status='PENDING' AND next_attempt_at<=clock_timestamp())
   OR (status='LEASED' AND lease_until<=clock_timestamp())
ORDER BY CASE WHEN status='PENDING' THEN next_attempt_at ELSE lease_until END,id
LIMIT 1 FOR UPDATE SKIP LOCKED;

-- name: LeaseIndexingJob :one
UPDATE indexing_jobs SET status='LEASED',lease_token=sqlc.arg(token),lease_until=sqlc.arg(until)
WHERE id=sqlc.arg(id) RETURNING *;

-- name: LockIndexingJob :one
SELECT * FROM indexing_jobs WHERE id=$1 FOR UPDATE;

-- name: CompleteIndexingJob :exec
UPDATE indexing_jobs SET status='DONE',lease_token=NULL,lease_until=NULL,completed_at=sqlc.arg(at)
WHERE id=sqlc.arg(id);

-- name: RetryIndexingJob :exec
UPDATE indexing_jobs SET status='PENDING',lease_token=NULL,lease_until=NULL,attempts=attempts+1,next_attempt_at=sqlc.arg(next_at)
WHERE id=sqlc.arg(id);

-- name: RecordIndexingFailure :exec
INSERT INTO indexing_failures(job_id,attempt,error_code,recorded_at) VALUES($1,$2,$3,$4);
