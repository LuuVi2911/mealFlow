CREATE TABLE users (
    id uuid PRIMARY KEY,
    email text NOT NULL CONSTRAINT users_email_unique UNIQUE,
    password_hash text NOT NULL,
    role text NOT NULL CHECK (role IN ('CUSTOMER', 'RESTAURANT_OWNER', 'DRIVER')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (email = lower(btrim(email)) AND email <> '')
);

CREATE TABLE account_invitations (
    token_hash bytea PRIMARY KEY CHECK (octet_length(token_hash) = 32),
    reserved_user_id uuid NOT NULL UNIQUE,
    role text NOT NULL CHECK (role IN ('RESTAURANT_OWNER', 'DRIVER')),
    expires_at timestamptz NOT NULL,
    consumed_at timestamptz,
    CHECK (consumed_at IS NULL OR consumed_at < expires_at)
);

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY,
    topic text NOT NULL CHECK (topic = 'mealflow.user.events.v1'),
    partition_key text NOT NULL CHECK (partition_key <> ''),
    aggregate_id uuid NOT NULL REFERENCES users(id),
    aggregate_version bigint NOT NULL CHECK (aggregate_version > 0),
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    event_bytes bytea NOT NULL CHECK (octet_length(event_bytes) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (aggregate_id, aggregate_version, ordinal)
);
CREATE INDEX outbox_unpublished_idx ON outbox_events (aggregate_id, aggregate_version, ordinal) WHERE published_at IS NULL;
