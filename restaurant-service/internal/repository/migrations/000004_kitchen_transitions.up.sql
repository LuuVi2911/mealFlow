ALTER TABLE restaurant_orders
  ADD COLUMN reason text NOT NULL DEFAULT '',
  ADD COLUMN previous_status text CHECK (previous_status IN ('ACCEPTED','PREPARING','READY')),
  ADD COLUMN prepared_loss boolean NOT NULL DEFAULT false,
  ADD CONSTRAINT ticket_cancelled_previous CHECK ((status = 'CANCELLED') = (previous_status IS NOT NULL)),
  ADD CONSTRAINT ticket_prepared_loss CHECK (NOT prepared_loss OR (status = 'CANCELLED' AND previous_status = 'READY'));

CREATE TABLE kitchen_command_results (
    actor_id uuid NOT NULL,
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    ticket_id uuid NOT NULL REFERENCES restaurant_orders(id),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    response_status integer NOT NULL CHECK (response_status=200),
    response_bytes bytea NOT NULL CHECK (octet_length(response_bytes)>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (actor_id,idempotency_key)
);
