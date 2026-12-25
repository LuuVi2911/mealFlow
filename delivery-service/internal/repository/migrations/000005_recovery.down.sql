DO $$ BEGIN
 IF EXISTS (SELECT FROM delivery_diagnostics WHERE disposition='PENDING' OR redriven_at IS NOT NULL)
 THEN RAISE EXCEPTION 'retain pending and audited cases'; END IF;
END $$;
DROP FUNCTION redrive_case(text,integer,bigint,text);
DROP FUNCTION inspect_case(text,integer,bigint);
ALTER TABLE delivery_diagnostics DROP COLUMN consumer_name,DROP COLUMN fingerprint,DROP COLUMN dependency,DROP COLUMN disposition,DROP COLUMN attempts,DROP COLUMN last_failure,
 DROP COLUMN next_attempt_at,DROP COLUMN correlation_id,DROP COLUMN redrive_actor,DROP COLUMN redrive_reason,
 DROP COLUMN redriven_at,DROP COLUMN resolved_at;
