ALTER TABLE outbox_events
    DROP CONSTRAINT outbox_events_aggregate_kind_check,
    DROP CONSTRAINT outbox_events_check,
    ALTER COLUMN order_id DROP NOT NULL,
    ADD CONSTRAINT outbox_events_identity CHECK (
        (aggregate_kind='driver' AND order_id IS NULL AND partition_key=aggregate_id::text)
        OR (aggregate_kind IN ('delivery','offer') AND order_id IS NOT NULL AND partition_key=order_id::text)
    );
