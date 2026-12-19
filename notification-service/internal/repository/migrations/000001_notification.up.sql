CREATE TABLE recipient_cursors (
    recipient_id uuid PRIMARY KEY,
    last_cursor bigint NOT NULL CHECK(last_cursor >= 0)
);

CREATE TABLE notifications (
    id uuid PRIMARY KEY,
    source_event_id text NOT NULL CHECK(source_event_id <> ''),
    recipient_id uuid NOT NULL REFERENCES recipient_cursors(recipient_id),
    channel text NOT NULL CHECK(channel='IN_APP'),
    cursor bigint NOT NULL CHECK(cursor > 0),
    order_id uuid NOT NULL,
    source_type text NOT NULL CHECK(source_type IN ('order.progress-updated','restaurant.ticket-created','delivery.offer-created')),
    correlation_id text NOT NULL CHECK(correlation_id <> ''),
    payload jsonb NOT NULL CHECK(jsonb_typeof(payload)='object'),
    created_at timestamptz NOT NULL,
    read_at timestamptz CHECK(read_at >= created_at),
    UNIQUE(source_event_id,recipient_id,channel),
    UNIQUE(recipient_id,cursor)
);

CREATE TABLE notification_deliveries (
    id uuid PRIMARY KEY,
    notification_id uuid NOT NULL UNIQUE REFERENCES notifications(id),
    status text NOT NULL CONSTRAINT notification_job_status_check CHECK(status='PENDING'),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts >= 0),
    next_attempt_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL
);
CREATE INDEX notification_delivery_due_idx ON notification_deliveries(next_attempt_at,id) WHERE status='PENDING';

CREATE TABLE processed_events (
    event_id text PRIMARY KEY CHECK(event_id <> ''),
    fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE notification_diagnostics (
    topic text NOT NULL CHECK(topic <> ''),
    partition integer NOT NULL CHECK(partition >= 0),
    offset_no bigint NOT NULL CHECK(offset_no >= 0),
    event_id text,
    order_id text,
    reason text NOT NULL CHECK(reason <> ''),
    event_key bytea,
    event_bytes bytea NOT NULL,
    event_headers jsonb NOT NULL CHECK(jsonb_typeof(event_headers)='array'),
    broker_timestamp timestamptz,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(topic,partition,offset_no)
);
CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK(topic='mealflow.notification.events.v1'),
    partition_key text NOT NULL,
    aggregate_id uuid NOT NULL REFERENCES notifications(id),
    order_id uuid NOT NULL,
    aggregate_version bigint NOT NULL CHECK(aggregate_version > 0),
    ordinal integer NOT NULL CHECK(ordinal >= 0),
    event_bytes bytea NOT NULL CHECK(octet_length(event_bytes)>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE(aggregate_id,aggregate_version,ordinal),
    CHECK(partition_key=order_id::text)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events(aggregate_id,aggregate_version,ordinal) WHERE published_at IS NULL;
