CREATE TABLE projection_clock (
    id boolean PRIMARY KEY CHECK(id),
    watermark bigint NOT NULL CHECK(watermark >= 0)
);
INSERT INTO projection_clock(id,watermark) VALUES(true,0);

CREATE TABLE restaurant_projections (
    id uuid PRIMARY KEY,
    source_version bigint NOT NULL CHECK(source_version >= 0),
    name text NOT NULL,
    description text NOT NULL,
    pickup_id text NOT NULL,
    zone text NOT NULL,
    archived boolean NOT NULL,
    source_fingerprint bytea,
    CHECK((source_version=0 AND archived AND source_fingerprint IS NULL) OR
          (source_version>0 AND name<>'' AND pickup_id<>'' AND zone<>'' AND source_fingerprint IS NOT NULL AND octet_length(source_fingerprint)=32))
);

CREATE TABLE food_projections (
    id uuid PRIMARY KEY,
    restaurant_id uuid NOT NULL REFERENCES restaurant_projections(id),
    source_version bigint NOT NULL CHECK(source_version > 0),
    document_version bigint NOT NULL CHECK(document_version > 0),
    watermark bigint NOT NULL CHECK(watermark > 0),
    name text NOT NULL CHECK(name <> ''),
    description text NOT NULL,
    unit_price_minor bigint NOT NULL CHECK(unit_price_minor >= 0),
    currency text NOT NULL CHECK(currency ~ '^[A-Z]{3}$'),
    category_id uuid NOT NULL,
    available boolean NOT NULL,
    archived boolean NOT NULL,
    popularity bigint NOT NULL DEFAULT 0 CHECK(popularity >= 0),
    source_fingerprint bytea NOT NULL CHECK(octet_length(source_fingerprint)=32)
);
CREATE INDEX food_restaurant_idx ON food_projections(restaurant_id,id);
CREATE INDEX food_watermark_idx ON food_projections(watermark,id);

CREATE TABLE indexing_jobs (
    id uuid PRIMARY KEY,
    food_id uuid NOT NULL REFERENCES food_projections(id),
    document_version bigint NOT NULL CHECK(document_version > 0),
    watermark bigint NOT NULL CHECK(watermark > 0),
    document jsonb NOT NULL CHECK(jsonb_typeof(document)='object'),
    status text NOT NULL CONSTRAINT indexing_job_status_check CHECK(status='PENDING'),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts >= 0),
    next_attempt_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    UNIQUE(food_id,document_version)
);
CREATE INDEX indexing_due_idx ON indexing_jobs(next_attempt_at,id) WHERE status='PENDING';
CREATE INDEX indexing_watermark_idx ON indexing_jobs(watermark,food_id);

CREATE TABLE indexing_failures (
    job_id uuid NOT NULL REFERENCES indexing_jobs(id),
    attempt integer NOT NULL CHECK(attempt > 0),
    error_code text NOT NULL CHECK(error_code <> ''),
    recorded_at timestamptz NOT NULL,
    PRIMARY KEY(job_id,attempt)
);
CREATE TABLE reindex_runs (
    id uuid PRIMARY KEY,
    target_index text NOT NULL UNIQUE CHECK(target_index <> ''),
    status text NOT NULL CHECK(status IN ('BUILDING','VALIDATING','COMPLETED','FAILED')),
    snapshot_watermark bigint NOT NULL CHECK(snapshot_watermark >= 0),
    applied_watermark bigint NOT NULL CHECK(applied_watermark >= 0),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE TABLE processed_events (
    event_id text PRIMARY KEY CHECK(event_id <> ''),
    fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE search_diagnostics (
    topic text NOT NULL CHECK(topic <> ''),
    partition integer NOT NULL CHECK(partition >= 0),
    offset_no bigint NOT NULL CHECK(offset_no >= 0),
    event_id text,
    order_id text,
    reason text NOT NULL CHECK(reason <> ''),
    event_key bytea,
    event_bytes bytea NOT NULL,
    event_headers jsonb NOT NULL CHECK(jsonb_typeof(event_headers)='array'),
    broker_timestamp timestamptz,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(topic,partition,offset_no)
);
