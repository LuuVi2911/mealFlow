CREATE TABLE event_archive (
    topic text NOT NULL CHECK (topic <> ''),
    partition integer NOT NULL CHECK (partition >= 0),
    offset_no bigint NOT NULL CHECK (offset_no >= 0),
    event_key bytea,
    event_bytes bytea,
    event_headers jsonb NOT NULL CHECK (jsonb_typeof(event_headers)='array'),
    broker_timestamp timestamptz,
    occurred_at timestamptz,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    event_id text,
    event_type text,
    event_version bigint,
    producer text,
    aggregate_id text,
    aggregate_version bigint,
    order_id text,
    partition_key text,
    correlation_id text,
    causation_id text,
    json_valid boolean NOT NULL,
    contract_valid boolean NOT NULL,
    route_valid boolean NOT NULL,
    metadata_valid boolean NOT NULL,
    event_id_hash bytea CHECK (event_id_hash IS NOT DISTINCT FROM sha256(convert_to(event_id,'UTF8'))),
    order_id_hash bytea CHECK (order_id_hash IS NOT DISTINCT FROM sha256(convert_to(order_id,'UTF8'))),
    correlation_id_hash bytea CHECK (correlation_id_hash IS NOT DISTINCT FROM sha256(convert_to(correlation_id,'UTF8'))),
    causation_id_hash bytea CHECK (causation_id_hash IS NOT DISTINCT FROM sha256(convert_to(causation_id,'UTF8'))),
    PRIMARY KEY (topic,partition,offset_no)
);
-- Hash lookup plus exact equality supports very large untrusted identifiers
-- without exceeding PostgreSQL B-tree index tuple limits.
CREATE INDEX event_archive_id_idx ON event_archive (event_id_hash);
CREATE INDEX event_archive_order_timeline_idx ON event_archive (order_id_hash,occurred_at,topic,partition,offset_no);
CREATE INDEX event_archive_correlation_timeline_idx ON event_archive (correlation_id_hash,occurred_at,topic,partition,offset_no);
CREATE INDEX event_archive_causation_idx ON event_archive (causation_id_hash);

CREATE TABLE archive_logical_events (
    event_id text NOT NULL CHECK (event_id <> ''),
    event_id_hash bytea PRIMARY KEY CHECK (event_id_hash = sha256(convert_to(event_id,'UTF8'))),
    topic text NOT NULL,
    partition integer NOT NULL,
    offset_no bigint NOT NULL,
    FOREIGN KEY (topic,partition,offset_no) REFERENCES event_archive(topic,partition,offset_no)
);

CREATE TABLE archive_conflicts (
    topic text NOT NULL,
    partition integer NOT NULL,
    offset_no bigint NOT NULL,
    event_id text NOT NULL,
    reason text NOT NULL CHECK (reason IN ('INCONSISTENT_EVENT_BYTES','EVENT_ID_HASH_COLLISION')),
    PRIMARY KEY (topic,partition,offset_no),
    FOREIGN KEY (topic,partition,offset_no) REFERENCES event_archive(topic,partition,offset_no)
);

CREATE FUNCTION reject_archive_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'archive records are append only' USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER event_archive_append_only BEFORE UPDATE OR DELETE ON event_archive FOR EACH ROW EXECUTE FUNCTION reject_archive_mutation();
CREATE TRIGGER archive_logical_append_only BEFORE UPDATE OR DELETE ON archive_logical_events FOR EACH ROW EXECUTE FUNCTION reject_archive_mutation();
CREATE TRIGGER archive_conflicts_append_only BEFORE UPDATE OR DELETE ON archive_conflicts FOR EACH ROW EXECUTE FUNCTION reject_archive_mutation();
