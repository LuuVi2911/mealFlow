CREATE TABLE drivers (
    id uuid PRIMARY KEY
);

CREATE TABLE driver_availability (
    driver_id uuid PRIMARY KEY REFERENCES drivers(id),
    zone_id text NOT NULL CHECK (zone_id <> ''),
    status text NOT NULL CHECK (status IN ('OFFLINE','AVAILABLE','OFFERED','BUSY')),
    version bigint NOT NULL CHECK (version > 0),
    available_since timestamptz,
    updated_at timestamptz NOT NULL,
    CHECK (status <> 'AVAILABLE' OR available_since IS NOT NULL),
    CHECK (status <> 'OFFLINE' OR available_since IS NULL)
);
CREATE INDEX driver_availability_matching_idx ON driver_availability(zone_id,available_since,driver_id) WHERE status='AVAILABLE';

CREATE TABLE deliveries (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    delivery_ref uuid NOT NULL UNIQUE,
    pickup_id text NOT NULL CHECK (pickup_id <> ''),
    pickup_zone text NOT NULL CHECK (pickup_zone <> ''),
    destination_zone text NOT NULL CHECK (destination_zone <> ''),
    route_version bigint NOT NULL CHECK (route_version > 0),
    status text NOT NULL CHECK (status IN ('WAITING_FOR_DRIVER','DRIVER_ASSIGNED','PICKED_UP','DELIVERING','DELIVERED','FAILED','CANCELLED')),
    version bigint NOT NULL CHECK (version > 0),
    created_at timestamptz NOT NULL,
    dispatch_deadline timestamptz NOT NULL CHECK (dispatch_deadline = created_at + interval '5 minutes'),
    correlation_id text NOT NULL CHECK (correlation_id <> ''),
    request_event_id text NOT NULL CHECK (request_event_id <> ''),
    terms_fingerprint bytea NOT NULL CHECK (octet_length(terms_fingerprint)=32)
);
CREATE INDEX deliveries_waiting_deadline_idx ON deliveries(dispatch_deadline,id) WHERE status='WAITING_FOR_DRIVER';

CREATE TABLE delivery_status_history (
    delivery_id uuid NOT NULL REFERENCES deliveries(id),
    version bigint NOT NULL CHECK (version > 0),
    status text NOT NULL CHECK (status IN ('WAITING_FOR_DRIVER','DRIVER_ASSIGNED','PICKED_UP','DELIVERING','DELIVERED','FAILED','CANCELLED')),
    cause_event_id text NOT NULL CHECK (cause_event_id <> ''),
    reason text NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (delivery_id,version)
);

CREATE TABLE processed_events (
    event_id text PRIMARY KEY CHECK (event_id <> ''),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE delivery_diagnostics (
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

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK (topic = 'mealflow.delivery.events.v1'),
    partition_key text NOT NULL,
    aggregate_id uuid NOT NULL,
    aggregate_kind text NOT NULL CHECK (aggregate_kind IN ('delivery','offer')),
    order_id uuid NOT NULL REFERENCES deliveries(order_id),
    aggregate_version bigint NOT NULL CHECK (aggregate_version > 0),
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes)>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (aggregate_kind,aggregate_id,aggregate_version,ordinal),
    CHECK (partition_key=order_id::text)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events(aggregate_kind,aggregate_id,aggregate_version,ordinal) WHERE published_at IS NULL;
