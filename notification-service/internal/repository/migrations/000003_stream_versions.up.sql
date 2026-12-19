ALTER TABLE notifications ADD COLUMN order_version bigint;
ALTER TABLE notifications ADD COLUMN stream_visible boolean NOT NULL DEFAULT true;
UPDATE notifications SET order_version=(payload->>'orderVersion')::bigint WHERE source_type='order.progress-updated';
ALTER TABLE notifications ADD CONSTRAINT notifications_order_version_check CHECK((source_type='order.progress-updated') = (order_version IS NOT NULL) AND (order_version IS NULL OR order_version>0));

CREATE TABLE recipient_order_versions (
    recipient_id uuid NOT NULL REFERENCES recipient_cursors(recipient_id),
    order_id uuid NOT NULL,
    last_version bigint NOT NULL CHECK(last_version > 0),
    PRIMARY KEY(recipient_id,order_id)
);
INSERT INTO recipient_order_versions(recipient_id,order_id,last_version)
SELECT recipient_id,order_id,max(order_version) FROM notifications WHERE order_version IS NOT NULL GROUP BY recipient_id,order_id;

WITH prior AS (
    SELECT id,order_version,max(order_version) OVER (
        PARTITION BY recipient_id,order_id ORDER BY cursor ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS previous_version
    FROM notifications WHERE order_version IS NOT NULL
)
UPDATE notifications n SET stream_visible=false FROM prior p WHERE n.id=p.id AND p.previous_version>=p.order_version;
