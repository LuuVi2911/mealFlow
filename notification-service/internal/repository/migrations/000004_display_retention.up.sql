ALTER TABLE notifications ADD COLUMN expired_at timestamptz;
ALTER TABLE recipient_cursors ADD COLUMN retention_floor bigint NOT NULL DEFAULT 0
    CHECK (retention_floor BETWEEN 0 AND last_cursor);
CREATE INDEX notifications_expirable_idx ON notifications(read_at,id)
    WHERE read_at IS NOT NULL AND expired_at IS NULL;
CREATE INDEX notifications_live_cursor_idx ON notifications(recipient_id,cursor)
    WHERE expired_at IS NULL;

CREATE VIEW expirable_displays AS
SELECT n.id,n.read_at
FROM notifications n
JOIN notification_deliveries d ON d.notification_id=n.id
WHERE n.read_at IS NOT NULL AND n.expired_at IS NULL
  AND d.status IN ('SUCCEEDED','FAILED')
  AND (SELECT count(*) FROM outbox_events e WHERE e.aggregate_id=n.id
       AND e.aggregate_version IN (1,2) AND e.ordinal=0 AND e.published_at IS NOT NULL)=2
  AND NOT EXISTS (SELECT 1 FROM outbox_events e WHERE e.aggregate_id=n.id AND e.published_at IS NULL);

CREATE FUNCTION expire_notification_displays(cutoff timestamptz) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp SET timezone = 'UTC' AS $$
DECLARE affected integer;
BEGIN
    IF cutoff IS NULL OR cutoff > clock_timestamp() - interval '1 month' THEN
        RAISE EXCEPTION 'unsafe display cutoff';
    END IF;
    IF NOT pg_try_advisory_xact_lock(10010) THEN
        RAISE EXCEPTION 'maintenance in progress';
    END IF;
    WITH candidates AS (
        SELECT n.id FROM notifications n JOIN expirable_displays e ON e.id=n.id
        WHERE e.read_at < cutoff AND n.expired_at IS NULL AND n.read_at < cutoff
        ORDER BY n.read_at,n.id LIMIT 500 FOR UPDATE OF n SKIP LOCKED
    ), expired AS (
        UPDATE notifications n SET payload='{}',expired_at=statement_timestamp()
        FROM candidates c WHERE n.id=c.id AND n.expired_at IS NULL AND n.read_at < cutoff
        RETURNING recipient_id,cursor
    ), advanced AS (
        UPDATE recipient_cursors c SET retention_floor=greatest(c.retention_floor,m.floor)
        FROM (SELECT recipient_id,max(cursor) AS floor FROM expired GROUP BY recipient_id) m
        WHERE c.recipient_id=m.recipient_id
    )
    SELECT count(*) INTO affected FROM expired;
    RETURN affected;
END;
$$;
REVOKE ALL ON FUNCTION expire_notification_displays(timestamptz) FROM PUBLIC;
