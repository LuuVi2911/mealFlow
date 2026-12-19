DROP INDEX assignments_active_accepted_idx;
DROP TABLE stall_alerts;
DROP TABLE review_entries;
ALTER TABLE assignments DROP CONSTRAINT assignment_delivery_identity;
DROP TABLE pickup_permissions;
ALTER TABLE command_results DROP COLUMN request_reason;
