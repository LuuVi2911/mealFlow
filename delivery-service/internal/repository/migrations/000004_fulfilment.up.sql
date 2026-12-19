ALTER TABLE command_results ADD COLUMN request_reason text NOT NULL DEFAULT '';

CREATE TABLE pickup_permissions (
    assignment_id uuid PRIMARY KEY REFERENCES assignments(id),
    grant_event_id text NOT NULL UNIQUE CHECK (grant_event_id <> ''),
    granted_at timestamptz NOT NULL,
    revoked_at timestamptz CHECK (revoked_at >= granted_at)
);

ALTER TABLE assignments ADD CONSTRAINT assignment_delivery_identity UNIQUE(id,delivery_id);
CREATE TABLE review_entries (
    assignment_id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL UNIQUE,
    stage text NOT NULL CHECK (stage IN ('PICKED_UP','DELIVERING')),
    reason text NOT NULL CHECK (reason <> ''),
    created_at timestamptz NOT NULL,
    FOREIGN KEY(assignment_id,delivery_id) REFERENCES assignments(id,delivery_id)
);

CREATE TABLE stall_alerts (
    assignment_id uuid PRIMARY KEY REFERENCES assignments(id),
    alerted_at timestamptz NOT NULL
);
CREATE INDEX assignments_active_accepted_idx ON assignments(accepted_at,id) WHERE released_at IS NULL;
