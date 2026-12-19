-- Restoring the prior check deliberately fails if durable ticket events exist.
ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_aggregate_kind_check;
ALTER TABLE outbox_events ADD CONSTRAINT outbox_events_aggregate_kind_check CHECK (aggregate_kind IN ('restaurant','food'));
DROP TABLE kitchen_diagnostics;
DROP TABLE processed_events;
DROP TABLE restaurant_order_items;
DROP TABLE restaurant_orders;
