DROP TABLE recipient_order_versions;
ALTER TABLE notifications DROP CONSTRAINT notifications_order_version_check, DROP COLUMN order_version, DROP COLUMN stream_visible;
