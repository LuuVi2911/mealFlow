ALTER TABLE outbox_events
    DROP CONSTRAINT outbox_events_identity,
    ALTER COLUMN order_id SET NOT NULL,
    ADD CONSTRAINT outbox_events_aggregate_kind_check CHECK (aggregate_kind IN ('delivery','offer')),
    ADD CONSTRAINT outbox_events_check CHECK (partition_key=order_id::text);
