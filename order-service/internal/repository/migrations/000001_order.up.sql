CREATE TABLE orders (
    id uuid PRIMARY KEY,
    customer_id uuid NOT NULL,
    restaurant_id uuid,
    restaurant_note text NOT NULL DEFAULT '',
    status text NOT NULL CHECK (status IN (
        'DRAFT', 'PAYMENT_PENDING', 'RESTAURANT_PENDING', 'CONFIRMED', 'READY_FOR_PICKUP',
        'PICKED_UP', 'DELIVERING', 'DELIVERED', 'EXPIRED', 'CANCELLED', 'PAYMENT_FAILED',
        'RESTAURANT_REJECTED', 'DELIVERY_FAILED'
    )),
    version bigint NOT NULL CHECK (version > 0),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    correlation_id text NOT NULL CHECK (correlation_id <> ''),
    current_quote_id uuid,
    payment_attempt_id uuid UNIQUE,
    ticket_id uuid UNIQUE,
    delivery_id uuid UNIQUE,
    assignment_id uuid UNIQUE,
    kitchen_status text CHECK (kitchen_status IN ('PENDING','ACCEPTED','PREPARING','READY','REJECTED','CANCELLED')),
    delivery_status text CHECK (delivery_status IN ('WAITING_FOR_DRIVER','DRIVER_ASSIGNED','PICKED_UP','DELIVERING','DELIVERED','FAILED','CANCELLED')),
    kitchen_cancellation_pending boolean NOT NULL DEFAULT false,
    review_required boolean NOT NULL DEFAULT false,
    UNIQUE (id, customer_id),
    CHECK (expires_at = created_at + interval '5 minutes'),
    CHECK (assignment_id IS NULL OR delivery_id IS NOT NULL),
    CHECK (status <> 'READY_FOR_PICKUP' OR (
        (kitchen_status = 'READY' AND delivery_status = 'DRIVER_ASSIGNED' AND assignment_id IS NOT NULL) IS TRUE
    )),
    CHECK (NOT kitchen_cancellation_pending OR status = 'DELIVERY_FAILED'),
    CHECK (NOT review_required OR status = 'DELIVERY_FAILED')
);

CREATE INDEX orders_due_drafts_idx ON orders (expires_at, id) WHERE status = 'DRAFT';
CREATE INDEX orders_customer_list_idx ON orders (customer_id, created_at, id);

CREATE TABLE draft_items (
    order_id uuid NOT NULL REFERENCES orders(id),
    line_no integer NOT NULL CHECK (line_no > 0),
    food_id uuid NOT NULL,
    quantity integer NOT NULL CHECK (quantity > 0),
    note text NOT NULL DEFAULT '',
    option_ids jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(option_ids) = 'array'),
    PRIMARY KEY (order_id, line_no)
);

CREATE TABLE draft_delivery (
    order_id uuid PRIMARY KEY REFERENCES orders(id),
    method text CHECK (method = 'HOME_DELIVERY'),
    destination_id text CHECK (destination_id <> ''),
    instructions text NOT NULL DEFAULT ''
);

CREATE TABLE order_quotes (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL,
    customer_id uuid NOT NULL,
    restaurant_id uuid NOT NULL,
    draft_version bigint NOT NULL CHECK (draft_version > 0),
    menu_version bigint NOT NULL CHECK (menu_version > 0),
    route_version bigint NOT NULL CHECK (route_version > 0),
    menu_terms jsonb NOT NULL CHECK (jsonb_typeof(menu_terms) = 'object'),
    route_terms jsonb NOT NULL CHECK (jsonb_typeof(route_terms) = 'object'),
    pickup_id text NOT NULL CHECK (pickup_id <> ''),
    destination_id text NOT NULL CHECK (destination_id <> ''),
    pickup_zone text NOT NULL CHECK (pickup_zone <> ''),
    destination_zone text NOT NULL CHECK (destination_zone <> ''),
    estimated_minutes integer NOT NULL CHECK (estimated_minutes >= 0),
    subtotal_minor bigint NOT NULL CHECK (subtotal_minor >= 0),
    delivery_fee_minor bigint NOT NULL CHECK (delivery_fee_minor >= 0),
    total_minor bigint NOT NULL CHECK (total_minor >= subtotal_minor),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at timestamptz NOT NULL,
    valid_until timestamptz NOT NULL,
    terms_fingerprint bytea NOT NULL CHECK (octet_length(terms_fingerprint) = 32),
    UNIQUE (order_id, id),
    FOREIGN KEY (order_id, customer_id) REFERENCES orders(id, customer_id),
    CHECK (total_minor - subtotal_minor = delivery_fee_minor),
    CHECK (valid_until > created_at)
);

ALTER TABLE orders
ADD CONSTRAINT orders_current_quote_fk
FOREIGN KEY (id, current_quote_id) REFERENCES order_quotes(order_id, id);

CREATE TABLE order_snapshots (
    order_id uuid PRIMARY KEY REFERENCES orders(id),
    quote_id uuid NOT NULL,
    restaurant_id uuid NOT NULL,
    restaurant_note text NOT NULL DEFAULT '',
    delivery_method text NOT NULL CHECK (delivery_method = 'HOME_DELIVERY'),
    destination_id text NOT NULL CHECK (destination_id <> ''),
    delivery_instructions text NOT NULL DEFAULT '',
    delivery_ref uuid NOT NULL UNIQUE,
    pickup_id text NOT NULL CHECK (pickup_id <> ''),
    pickup_zone text NOT NULL CHECK (pickup_zone <> ''),
    destination_zone text NOT NULL CHECK (destination_zone <> ''),
    menu_version bigint NOT NULL CHECK (menu_version > 0),
    route_version bigint NOT NULL CHECK (route_version > 0),
    menu_terms jsonb NOT NULL CHECK (jsonb_typeof(menu_terms) = 'object'),
    route_terms jsonb NOT NULL CHECK (jsonb_typeof(route_terms) = 'object'),
    estimated_minutes integer NOT NULL CHECK (estimated_minutes >= 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    subtotal_minor bigint NOT NULL CHECK (subtotal_minor >= 0),
    delivery_fee_minor bigint NOT NULL CHECK (delivery_fee_minor >= 0),
    total_minor bigint NOT NULL CHECK (total_minor >= subtotal_minor),
    terms_fingerprint bytea NOT NULL CHECK (octet_length(terms_fingerprint) = 32),
    accepted_at timestamptz NOT NULL,
    FOREIGN KEY (order_id, quote_id) REFERENCES order_quotes(order_id, id),
    CHECK (total_minor - subtotal_minor = delivery_fee_minor)
);

CREATE TABLE order_items (
    order_id uuid NOT NULL REFERENCES order_snapshots(order_id),
    line_no integer NOT NULL CHECK (line_no > 0),
    food_id uuid NOT NULL,
    name text NOT NULL CHECK (name <> ''),
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price_minor bigint NOT NULL CHECK (unit_price_minor >= 0),
    options jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(options) = 'array'),
    note text NOT NULL DEFAULT '',
    PRIMARY KEY (order_id, line_no)
);

CREATE TABLE order_history (
    order_id uuid NOT NULL REFERENCES orders(id),
    version bigint NOT NULL CHECK (version > 0),
    order_status text NOT NULL CHECK (order_status IN (
        'DRAFT', 'PAYMENT_PENDING', 'RESTAURANT_PENDING', 'CONFIRMED', 'READY_FOR_PICKUP',
        'PICKED_UP', 'DELIVERING', 'DELIVERED', 'EXPIRED', 'CANCELLED', 'PAYMENT_FAILED',
        'RESTAURANT_REJECTED', 'DELIVERY_FAILED'
    )),
    kitchen_status text CHECK (kitchen_status IN ('PENDING','ACCEPTED','PREPARING','READY','REJECTED','CANCELLED')),
    delivery_status text CHECK (delivery_status IN ('WAITING_FOR_DRIVER','DRIVER_ASSIGNED','PICKED_UP','DELIVERING','DELIVERED','FAILED','CANCELLED')),
    cause text NOT NULL CHECK (cause <> ''),
    cause_event_id text CHECK (cause_event_id <> ''),
    reason text NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (order_id, version)
);

CREATE TABLE pickup_grants (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES orders(id),
    delivery_id uuid NOT NULL,
    assignment_id uuid NOT NULL,
    order_version bigint NOT NULL,
    authorized_at timestamptz NOT NULL,
    UNIQUE (order_id, assignment_id),
    FOREIGN KEY (order_id, order_version) REFERENCES order_history(order_id, version)
);

CREATE TABLE command_results (
    actor_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    order_id uuid NOT NULL REFERENCES orders(id),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    response_status integer NOT NULL CHECK (response_status >= 200 AND response_status < 300),
    response_bytes bytea NOT NULL CHECK (octet_length(response_bytes) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (actor_id, operation, idempotency_key)
);

CREATE TABLE processed_events (
    consumer_name text NOT NULL CHECK (consumer_name <> ''),
    event_id text NOT NULL CHECK (event_id <> ''),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE pending_events (
    consumer_name text NOT NULL,
    event_id text NOT NULL,
    order_id uuid NOT NULL,
    dependency text NOT NULL CHECK (dependency <> ''),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes) > 0),
    topic text NOT NULL CHECK (topic <> ''),
    partition integer NOT NULL CHECK (partition >= 0),
    offset_no bigint NOT NULL CHECK (offset_no >= 0),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer_name, event_id),
    FOREIGN KEY (consumer_name, event_id) REFERENCES processed_events(consumer_name, event_id)
);
CREATE INDEX pending_events_due_idx ON pending_events (consumer_name, next_attempt_at, event_id);

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK (topic = 'mealflow.order.events.v1'),
    partition_key text NOT NULL,
    aggregate_id uuid NOT NULL REFERENCES orders(id),
    aggregate_version bigint NOT NULL CHECK (aggregate_version > 0),
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (aggregate_id, aggregate_version, ordinal),
    CHECK (partition_key = aggregate_id::text)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events (aggregate_id, aggregate_version, ordinal) WHERE published_at IS NULL;
