-- name: CheckWriter :one
SELECT (NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off')::boolean AS writable;

-- name: WriteHeartbeat :one
UPDATE browse_heartbeat SET written_at=clock_timestamp(),wal_position=pg_current_wal_insert_lsn(),
    timeline=('x'||left(pg_walfile_name(pg_current_wal_insert_lsn()),8))::bit(32)::integer
WHERE singleton RETURNING source_id;

-- name: BrowseLag :one
SELECT coalesce(browse_lag_us($1::uuid),-1)::bigint AS lag_us;
