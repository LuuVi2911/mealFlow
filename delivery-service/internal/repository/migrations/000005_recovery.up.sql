ALTER TABLE delivery_diagnostics
 ADD COLUMN consumer_name text GENERATED ALWAYS AS ('mealflow-delivery-workflow-v1'::text) STORED,
 ADD COLUMN fingerprint bytea GENERATED ALWAYS AS (sha256(event_bytes)) STORED,
 ADD COLUMN dependency text,
 ADD COLUMN disposition text NOT NULL DEFAULT 'QUARANTINED' CHECK (disposition IN ('PENDING','QUARANTINED','APPLIED','SATISFIED')),
 ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 8),
 ADD COLUMN last_failure timestamptz NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN next_attempt_at timestamptz,
 ADD COLUMN correlation_id text,
 ADD COLUMN redrive_actor text,
 ADD COLUMN redrive_reason text,
 ADD COLUMN redriven_at timestamptz,
 ADD COLUMN resolved_at timestamptz,
 ADD CONSTRAINT delivery_due CHECK ((disposition='PENDING')=(next_attempt_at IS NOT NULL));
UPDATE delivery_diagnostics SET last_failure=recorded_at;
CREATE INDEX delivery_due_idx ON delivery_diagnostics(next_attempt_at,event_id) WHERE disposition='PENDING';
CREATE INDEX delivery_unresolved_idx ON delivery_diagnostics(recorded_at) WHERE disposition='QUARANTINED';

CREATE FUNCTION inspect_case(text,integer,bigint) RETURNS SETOF delivery_diagnostics
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
 SELECT * FROM public.delivery_diagnostics WHERE topic=$1 AND partition=$2 AND offset_no=$3
$$;
REVOKE ALL ON FUNCTION inspect_case(text,integer,bigint) FROM PUBLIC;

CREATE FUNCTION redrive_case(text,integer,bigint,text) RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
 WITH claimed AS (
 UPDATE public.delivery_diagnostics d SET redrive_actor=session_user,redrive_reason=$4,
 redriven_at=clock_timestamp(),disposition='PENDING',next_attempt_at=clock_timestamp()
 WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND $4 ~ '^[A-Z][A-Z0-9_]{2,63}$'
 AND disposition='QUARANTINED' AND attempts=8 AND reason='REPLAY_EXHAUSTED' AND redriven_at IS NULL
 AND EXISTS (SELECT FROM public.processed_events r WHERE r.event_id=d.event_id AND r.fingerprint=sha256(d.event_bytes))
 RETURNING 1)
 SELECT EXISTS(SELECT FROM claimed)
$$;
REVOKE ALL ON FUNCTION redrive_case(text,integer,bigint,text) FROM PUBLIC;
CREATE INDEX delivery_waiting_idx ON delivery_diagnostics(order_id)
 WHERE disposition='PENDING' AND dependency='ASSIGNMENT_NOT_FOUND';
