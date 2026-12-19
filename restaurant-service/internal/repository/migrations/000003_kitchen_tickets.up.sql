ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_aggregate_kind_check;
ALTER TABLE outbox_events ADD CONSTRAINT outbox_events_aggregate_kind_check CHECK (aggregate_kind IN ('restaurant','food','ticket'));

CREATE TABLE restaurant_orders (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    restaurant_id uuid NOT NULL REFERENCES restaurants(id),
    owner_user_id uuid NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING','ACCEPTED','PREPARING','READY','REJECTED','CANCELLED')),
    version bigint NOT NULL CHECK (version > 0),
    restaurant_note text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL,
    response_deadline timestamptz NOT NULL CHECK (response_deadline > created_at),
    correlation_id text NOT NULL CHECK (correlation_id <> ''),
    request_event_id text NOT NULL CHECK (request_event_id <> ''),
    terms_fingerprint bytea NOT NULL CHECK (octet_length(terms_fingerprint)=32)
);
CREATE INDEX restaurant_orders_due_idx ON restaurant_orders(response_deadline,id) WHERE status='PENDING';
CREATE INDEX restaurant_orders_owner_idx ON restaurant_orders(restaurant_id,owner_user_id,created_at,id);

CREATE TABLE restaurant_order_items (
    ticket_id uuid NOT NULL REFERENCES restaurant_orders(id),
    line_no integer NOT NULL CHECK (line_no > 0),
    food_id uuid NOT NULL,
    name text NOT NULL CHECK (name <> ''),
    quantity integer NOT NULL CHECK (quantity > 0),
    options jsonb NOT NULL CHECK (jsonb_typeof(options)='array'),
    note text NOT NULL DEFAULT '',
    PRIMARY KEY (ticket_id,line_no)
);

CREATE TABLE processed_events (
    event_id text PRIMARY KEY CHECK (event_id <> ''),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE kitchen_diagnostics (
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
