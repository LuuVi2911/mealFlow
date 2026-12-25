CREATE TABLE IF NOT EXISTS order_views (
    order_id uuid PRIMARY KEY,
    customer_id uuid NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at = created_at + interval '5 minutes'),
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0)
);

CREATE INDEX IF NOT EXISTS order_views_customer_idx
    ON order_views(customer_id, created_at DESC, order_id DESC) WHERE version > 0;

CREATE TABLE IF NOT EXISTS order_view_history (
    order_id uuid NOT NULL REFERENCES order_views(order_id),
    version bigint NOT NULL CHECK (version > 0),
    payload jsonb NOT NULL,
    PRIMARY KEY (order_id,version)
);

CREATE TABLE IF NOT EXISTS order_view_receipts (
    event_id text PRIMARY KEY,
    fingerprint bytea NOT NULL
);

CREATE TABLE IF NOT EXISTS order_view_diagnostics (
    topic text NOT NULL,
    partition integer NOT NULL,
    offset_no bigint NOT NULL,
    event_key bytea,
    event_bytes bytea NOT NULL,
    event_headers jsonb NOT NULL,
    broker_timestamp timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic,partition,offset_no)
);
