DO $$ BEGIN
 IF EXISTS (SELECT FROM recipient_driver_versions) THEN RAISE EXCEPTION 'retain driver status history'; END IF;
END $$;
DROP TABLE recipient_driver_versions;
ALTER TABLE notifications
    DROP CONSTRAINT notifications_driver_status_check,
    DROP CONSTRAINT notifications_source_type_check,
    DROP COLUMN driver_version,
    ALTER COLUMN order_id SET NOT NULL,
    ADD CONSTRAINT notifications_source_type_check CHECK (source_type IN ('order.progress-updated','restaurant.ticket-created','delivery.offer-created'));
