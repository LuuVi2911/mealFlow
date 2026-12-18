-- name: LockInvitation :one
SELECT 1 FROM account_invitations WHERE token_hash = $1 FOR UPDATE;

-- name: ClaimInvitation :one
UPDATE account_invitations
SET consumed_at = statement_timestamp()
WHERE token_hash = $1 AND consumed_at IS NULL AND expires_at > statement_timestamp()
RETURNING reserved_user_id, role;

-- name: CreateUser :one
INSERT INTO users (id, email, password_hash, role)
VALUES ($1, $2, $3, $4)
RETURNING id, email, role, created_at;

-- name: InsertRegistrationEvent :exec
INSERT INTO outbox_events (event_id, topic, partition_key, aggregate_id, aggregate_version, ordinal, event_bytes)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: SeedInvitation :exec
INSERT INTO account_invitations (token_hash, reserved_user_id, role, expires_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (reserved_user_id) DO NOTHING;

-- name: GetInvitationMapping :one
SELECT token_hash, role FROM account_invitations WHERE reserved_user_id = $1;

-- name: FindCredentials :one
SELECT id, role, password_hash
FROM users
WHERE email = $1;
