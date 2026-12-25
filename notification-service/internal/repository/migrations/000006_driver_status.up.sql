ALTER TABLE notifications
    DROP CONSTRAINT notifications_source_type_check,
    ALTER COLUMN order_id DROP NOT NULL,
    ADD COLUMN driver_version bigint,
    ADD CONSTRAINT notifications_source_type_check CHECK (source_type IN ('order.progress-updated','restaurant.ticket-created','delivery.offer-created','delivery.driver-status-changed')),
    ADD CONSTRAINT notifications_driver_status_check CHECK (
        (source_type='delivery.driver-status-changed') = (order_id IS NULL)
        AND (source_type='delivery.driver-status-changed') = (driver_version IS NOT NULL)
        AND (driver_version IS NULL OR driver_version>0)
    );

CREATE TABLE recipient_driver_versions (
    recipient_id uuid PRIMARY KEY,
    last_version bigint NOT NULL CHECK (last_version>0)
);
