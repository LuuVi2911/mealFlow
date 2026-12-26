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

ALTER TABLE order_view_diagnostics ADD COLUMN IF NOT EXISTS resolved_at timestamptz;
ALTER TABLE order_view_diagnostics ADD COLUMN IF NOT EXISTS resolution text;
ALTER TABLE order_view_diagnostics ADD COLUMN IF NOT EXISTS resolved_by text;
CREATE INDEX IF NOT EXISTS order_view_unresolved_idx
    ON order_view_diagnostics(topic,partition,offset_no) WHERE resolved_at IS NULL;

ALTER TABLE order_views ADD COLUMN IF NOT EXISTS seen_version bigint NOT NULL DEFAULT 0;
UPDATE order_views o SET seen_version=(
    SELECT max(h.version) FROM order_view_history h WHERE h.order_id=o.order_id
)
WHERE o.seen_version=0 AND EXISTS (SELECT 1 FROM order_view_history h WHERE h.order_id=o.order_id);
CREATE INDEX IF NOT EXISTS order_views_gap_idx ON order_views(order_id) WHERE seen_version>version;

CREATE TABLE IF NOT EXISTS order_query_heartbeat (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source uuid NOT NULL DEFAULT gen_random_uuid(),
    revision bigint NOT NULL DEFAULT 0
);
INSERT INTO order_query_heartbeat(singleton) VALUES (true) ON CONFLICT DO NOTHING;

ALTER TABLE order_query_heartbeat ADD COLUMN IF NOT EXISTS timeline integer;
ALTER TABLE order_query_heartbeat ADD COLUMN IF NOT EXISTS wal_position pg_lsn;
ALTER TABLE order_query_heartbeat ADD COLUMN IF NOT EXISTS written_at timestamptz;

CREATE OR REPLACE FUNCTION order_query_timeline() RETURNS integer
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT timeline_id FROM pg_control_checkpoint()
$$;

CREATE OR REPLACE FUNCTION order_query_replayed(expected_source uuid, expected_revision bigint)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
    SELECT pg_is_in_recovery() AND NOT pg_is_wal_replay_paused()
        AND current_setting('transaction_read_only')='on'
        AND EXISTS(
            SELECT 1 FROM public.order_query_heartbeat h
            JOIN pg_stat_wal_receiver r ON r.received_tli=h.timeline AND r.status='streaming'
            WHERE h.singleton AND h.source=expected_source AND h.revision>=expected_revision
              AND pg_last_wal_replay_lsn()>=h.wal_position
              AND clock_timestamp()-h.written_at BETWEEN interval '0 seconds' AND interval '2 seconds'
        )
$$;
REVOKE ALL ON FUNCTION order_query_timeline() FROM PUBLIC;
REVOKE ALL ON FUNCTION order_query_replayed(uuid,bigint) FROM PUBLIC;
