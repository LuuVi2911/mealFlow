CREATE TABLE payments (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    attempt_id uuid NOT NULL UNIQUE,
    correlation_id text NOT NULL CHECK (correlation_id <> ''),
    created_at timestamptz NOT NULL,
    UNIQUE (id, order_id),
    UNIQUE (id, attempt_id)
);

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK (topic = 'mealflow.payment.events.v1'),
    partition_key text NOT NULL,
    aggregate_id uuid NOT NULL,
    order_id uuid NOT NULL,
    aggregate_version bigint NOT NULL CHECK (aggregate_version = 1),
    ordinal integer NOT NULL CHECK (ordinal = 0),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (aggregate_id, aggregate_version, ordinal),
    FOREIGN KEY (aggregate_id,order_id) REFERENCES payments(id,order_id),
    CHECK (partition_key = order_id::text)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events (aggregate_id,aggregate_version,ordinal) WHERE published_at IS NULL;

CREATE TABLE payment_attempts (
    id uuid PRIMARY KEY,
    payment_id uuid NOT NULL UNIQUE,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    decision text NOT NULL CHECK (decision IN ('AUTHORIZED','FAILED')),
    result_code text NOT NULL CHECK (result_code IN ('APPROVED','DECLINED')),
    request_event_id text NOT NULL CHECK (request_event_id <> ''),
    outcome_event_id uuid NOT NULL UNIQUE REFERENCES outbox_events(event_id),
    decided_at timestamptz NOT NULL,
    FOREIGN KEY (payment_id,id) REFERENCES payments(id,attempt_id),
    CHECK ((decision='AUTHORIZED' AND result_code='APPROVED') OR (decision='FAILED' AND result_code='DECLINED'))
);

CREATE TABLE processed_events (
    event_id text PRIMARY KEY CHECK (event_id <> ''),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE payment_diagnostics (
    topic text NOT NULL CHECK (topic <> ''),
    partition integer NOT NULL CHECK (partition >= 0),
    offset_no bigint NOT NULL CHECK (offset_no >= 0),
    event_id text,
    order_id text,
    reason text NOT NULL CHECK (reason <> ''),
    event_key bytea,
    event_bytes bytea NOT NULL,
    event_headers jsonb NOT NULL CHECK (jsonb_typeof(event_headers)='array'),
    broker_timestamp timestamptz,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic,partition,offset_no)
);
