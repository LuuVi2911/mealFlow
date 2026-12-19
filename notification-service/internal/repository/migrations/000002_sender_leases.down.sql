-- V1 cannot represent live leases or terminal outcomes. A down migration
-- must only run on a disposable empty/pending fixture.
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_job_v1_pending_check CHECK(status='PENDING');
DROP TABLE simulated_send_receipts;
DROP INDEX notification_delivery_lease_due_idx;
ALTER TABLE notification_deliveries DROP CONSTRAINT notification_job_lease_pair,
 DROP CONSTRAINT notification_job_lease_state, DROP CONSTRAINT notification_job_terminal_state,
 DROP COLUMN lease_token, DROP COLUMN lease_until, DROP COLUMN attempted_lease_token, DROP COLUMN last_result, DROP COLUMN terminal_at;
ALTER TABLE notification_deliveries DROP CONSTRAINT notification_job_status_check;
ALTER TABLE notification_deliveries RENAME CONSTRAINT notification_job_v1_pending_check TO notification_job_status_check;
