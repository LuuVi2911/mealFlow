DROP TABLE workflow_diagnostics;
ALTER TABLE pending_events DROP COLUMN event_key, DROP COLUMN event_headers, DROP COLUMN broker_timestamp;
