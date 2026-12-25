DO $$ BEGIN
    IF EXISTS (SELECT FROM workflow_diagnostics WHERE redriven_at IS NOT NULL) THEN
        RAISE EXCEPTION 'preserve redrive audit before downgrading';
    END IF;
END $$;
DROP FUNCTION inspect_workflow(text,text,integer,bigint);
DROP FUNCTION redrive_workflow(text,text,integer,bigint,text);
ALTER TABLE workflow_diagnostics DROP COLUMN correlation_id, DROP COLUMN fingerprint,
    DROP COLUMN dependency, DROP COLUMN attempts, DROP COLUMN first_failed_at,
    DROP COLUMN disposition, DROP COLUMN redrive_actor, DROP COLUMN redrive_reason,
    DROP COLUMN redriven_at, DROP COLUMN resolved_at;
ALTER TABLE processed_events DROP COLUMN fingerprint;
DROP INDEX pending_events_order_idx;
