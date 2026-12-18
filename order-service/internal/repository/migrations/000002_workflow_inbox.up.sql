ALTER TABLE pending_events
    ADD COLUMN event_key bytea,
    ADD COLUMN event_headers jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(event_headers)='array'),
    ADD COLUMN broker_timestamp timestamptz;

CREATE TABLE workflow_diagnostics (
    consumer_name text NOT NULL CHECK (consumer_name <> ''),
    topic text NOT NULL CHECK (topic <> ''),
    partition integer NOT NULL CHECK (partition >= 0),
    offset_no bigint NOT NULL CHECK (offset_no >= 0),
    event_id text,
    order_id text,
    event_key bytea,
    event_bytes bytea,
    event_headers jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(event_headers)='array'),
    broker_timestamp timestamptz,
    reason text NOT NULL CHECK (reason <> ''),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer_name, topic, partition, offset_no)
);
CREATE INDEX workflow_diagnostics_order_idx ON workflow_diagnostics(order_id,recorded_at);
