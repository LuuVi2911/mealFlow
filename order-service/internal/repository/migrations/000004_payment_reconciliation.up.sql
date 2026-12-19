CREATE TABLE payment_reconciliations (
    order_id uuid PRIMARY KEY REFERENCES orders(id),
    attempt_id uuid NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL,
    lease_token uuid,
    lease_until timestamptz,
    last_error text NOT NULL DEFAULT '',
    last_outcome_bytes bytea,
    escalated_at timestamptz,
    resolved_at timestamptz,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);
CREATE INDEX payment_reconciliations_due_idx ON payment_reconciliations(next_attempt_at,order_id) WHERE escalated_at IS NULL AND resolved_at IS NULL;
