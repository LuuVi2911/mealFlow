ALTER TABLE delivery_offers ADD CONSTRAINT offer_assignment_identity UNIQUE(id,delivery_id,driver_id);
CREATE TABLE assignments (
    id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL UNIQUE REFERENCES deliveries(id),
    driver_id uuid NOT NULL REFERENCES drivers(id),
    offer_id uuid NOT NULL UNIQUE,
    accepted_at timestamptz NOT NULL,
    released_at timestamptz CHECK (released_at >= accepted_at),
    FOREIGN KEY(offer_id,delivery_id,driver_id) REFERENCES delivery_offers(id,delivery_id,driver_id)
);
CREATE UNIQUE INDEX assignments_active_driver_idx ON assignments(driver_id) WHERE released_at IS NULL;

CREATE TABLE command_results (
    actor_id uuid NOT NULL REFERENCES drivers(id),
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    target_kind text NOT NULL CHECK (target_kind IN ('offer','delivery')),
    target_id uuid NOT NULL,
    action text NOT NULL CHECK (action <> ''),
    response_bytes bytea NOT NULL CHECK (octet_length(response_bytes)>0),
    PRIMARY KEY(actor_id,idempotency_key)
);
