CREATE TABLE order_workflow_facts (
    order_id uuid NOT NULL REFERENCES orders(id),
    source_kind text NOT NULL CHECK (source_kind IN ('kitchen','delivery')),
    source_version bigint NOT NULL CHECK (source_version > 1),
    aggregate_id uuid NOT NULL,
    event_type text NOT NULL CHECK (event_type <> ''),
    event_id text NOT NULL CHECK (event_id <> ''),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    driver_id uuid,
    PRIMARY KEY(order_id,source_kind,source_version),
    UNIQUE(event_id)
);

CREATE TABLE order_delivery_offer_links (
    event_id text PRIMARY KEY CHECK(event_id <> ''),
    order_id uuid NOT NULL REFERENCES orders(id),
    offer_id uuid NOT NULL UNIQUE,
    driver_id uuid NOT NULL,
    request_event_id uuid NOT NULL REFERENCES outbox_events(event_id),
    pickup_zone text NOT NULL CHECK(pickup_zone <> ''),
    destination_zone text NOT NULL CHECK(destination_zone <> ''),
    expires_at timestamptz NOT NULL
);
CREATE INDEX order_delivery_offer_order_idx ON order_delivery_offer_links(order_id);

CREATE TABLE order_reviews (
    order_id uuid PRIMARY KEY REFERENCES orders(id),
    delivery_id uuid NOT NULL,
    assignment_id uuid NOT NULL UNIQUE,
    stage text NOT NULL CHECK(stage IN ('PICKED_UP','DELIVERING')),
    reason text NOT NULL CHECK(reason <> ''),
    event_id text NOT NULL UNIQUE,
    recorded_at timestamptz NOT NULL
);

CREATE TABLE kitchen_stall_alerts (
    order_id uuid NOT NULL REFERENCES orders(id),
    kitchen_status text NOT NULL CHECK(kitchen_status IN ('ACCEPTED','PREPARING')),
    alerted_at timestamptz NOT NULL,
    PRIMARY KEY(order_id,kitchen_status)
);
