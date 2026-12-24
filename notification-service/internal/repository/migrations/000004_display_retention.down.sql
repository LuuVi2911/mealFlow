-- Restore a backup before downgrading an installation with expired displays.
DO $$ BEGIN
    IF EXISTS (SELECT FROM notifications WHERE expired_at IS NOT NULL) THEN
        RAISE EXCEPTION 'restore retained payloads before downgrade';
    END IF;
END $$;
DROP FUNCTION expire_notification_displays(timestamptz);
DROP VIEW expirable_displays;
ALTER TABLE notifications DROP COLUMN expired_at;
ALTER TABLE recipient_cursors DROP COLUMN retention_floor;
