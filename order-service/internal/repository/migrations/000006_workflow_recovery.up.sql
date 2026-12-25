-- Older applied receipts have no retained payload. Never infer their identity from a later delivery.
ALTER TABLE processed_events ADD COLUMN fingerprint bytea CHECK (octet_length(fingerprint)=32);
UPDATE processed_events r SET fingerprint=sha256(p.event_bytes)
FROM pending_events p WHERE (p.consumer_name,p.event_id)=(r.consumer_name,r.event_id);

ALTER TABLE workflow_diagnostics
    ADD COLUMN correlation_id text,
    ADD COLUMN fingerprint bytea GENERATED ALWAYS AS (sha256(event_bytes)) STORED,
    ADD COLUMN dependency text,
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts>=0),
    ADD COLUMN first_failed_at timestamptz,
    ADD COLUMN disposition text NOT NULL DEFAULT 'QUARANTINED'
        CHECK (disposition IN ('QUARANTINED','PENDING','APPLIED','REJECTED')),
    ADD COLUMN redrive_actor text,
    ADD COLUMN redrive_reason text,
    ADD COLUMN redriven_at timestamptz,
    ADD COLUMN resolved_at timestamptz;
CREATE INDEX workflow_unresolved_idx ON workflow_diagnostics(consumer_name,recorded_at)
    WHERE disposition='QUARANTINED';

-- Grant only EXECUTE to individual operator logins. The authenticated session supplies the actor.
CREATE FUNCTION redrive_workflow(grp text, src text, part integer, pos bigint, repair text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public,pg_temp AS $$
DECLARE item public.workflow_diagnostics%ROWTYPE;
BEGIN
    IF repair IS NULL OR repair !~ '^[A-Z0-9_]{1,128}$' THEN
        RAISE EXCEPTION 'invalid repair reason';
    END IF;
    UPDATE public.workflow_diagnostics
    SET disposition='PENDING', redrive_actor=session_user, redrive_reason=repair, redriven_at=clock_timestamp()
    WHERE consumer_name=grp AND topic=src AND partition=part AND offset_no=pos
      AND disposition='QUARANTINED' AND reason='REPLAY_EXHAUSTED'
      AND dependency IS NOT NULL AND redriven_at IS NULL
    RETURNING * INTO item;
    IF NOT FOUND THEN RETURN false; END IF;
    INSERT INTO public.pending_events(consumer_name,event_id,order_id,dependency,event_bytes,topic,
        partition,offset_no,event_key,event_headers,broker_timestamp)
    SELECT grp,item.event_id,item.order_id::uuid,item.dependency,item.event_bytes,src,part,pos,
           item.event_key,item.event_headers,item.broker_timestamp
    FROM public.processed_events r
    WHERE r.consumer_name=grp AND r.event_id=item.event_id AND r.fingerprint=item.fingerprint;
    IF NOT FOUND THEN RAISE EXCEPTION 'receipt mismatch'; END IF;
    RETURN true;
END $$;
REVOKE ALL ON FUNCTION redrive_workflow(text,text,integer,bigint,text) FROM PUBLIC;

-- Inspection is scoped to one coordinate. No table grant is needed by the operator.
CREATE FUNCTION inspect_workflow(grp text, src text, part integer, pos bigint)
RETURNS SETOF workflow_diagnostics LANGUAGE sql STABLE SECURITY DEFINER
SET search_path=pg_catalog,public,pg_temp AS $$
    SELECT * FROM public.workflow_diagnostics
    WHERE consumer_name=grp AND topic=src AND partition=part AND offset_no=pos
$$;
REVOKE ALL ON FUNCTION inspect_workflow(text,text,integer,bigint) FROM PUBLIC;

CREATE INDEX pending_events_order_idx ON pending_events(consumer_name,order_id);
