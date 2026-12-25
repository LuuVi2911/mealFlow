CREATE INDEX kitchen_recovery_event_idx ON kitchen_diagnostics(event_id)
WHERE disposition IN ('PENDING','QUARANTINED');
