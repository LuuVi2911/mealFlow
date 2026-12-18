ALTER TABLE food_items
    ADD COLUMN create_fingerprint bytea,
    ADD COLUMN create_response jsonb,
    ADD CONSTRAINT food_create_replay_complete CHECK ((create_fingerprint IS NULL) = (create_response IS NULL));

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK (topic = 'mealflow.restaurant.events.v1'),
    partition_key text NOT NULL CHECK (partition_key <> ''),
    aggregate_id uuid NOT NULL,
    aggregate_kind text NOT NULL CHECK (aggregate_kind IN ('restaurant', 'food')),
    aggregate_version bigint NOT NULL CHECK (aggregate_version > 0),
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (aggregate_kind, aggregate_id, aggregate_version, ordinal)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events (aggregate_kind, aggregate_id, aggregate_version, ordinal) WHERE published_at IS NULL;
