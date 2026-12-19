ALTER TABLE notification_deliveries DROP CONSTRAINT notification_job_status_check;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_job_status_check CHECK(status IN ('PENDING','LEASED','SUCCEEDED','FAILED'));
ALTER TABLE notification_deliveries ADD COLUMN lease_token uuid;
ALTER TABLE notification_deliveries ADD COLUMN lease_until timestamptz;
ALTER TABLE notification_deliveries ADD COLUMN attempted_lease_token uuid;
ALTER TABLE notification_deliveries ADD COLUMN last_result text NOT NULL DEFAULT '';
ALTER TABLE notification_deliveries ADD COLUMN terminal_at timestamptz;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_job_lease_pair CHECK((lease_token IS NULL) = (lease_until IS NULL));
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_job_lease_state CHECK((status='LEASED') = (lease_token IS NOT NULL));
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_job_terminal_state CHECK((status IN ('SUCCEEDED','FAILED')) = (terminal_at IS NOT NULL));
CREATE INDEX notification_delivery_lease_due_idx ON notification_deliveries(lease_until,id) WHERE status='LEASED';

CREATE TABLE simulated_send_receipts (
    delivery_id uuid PRIMARY KEY REFERENCES notification_deliveries(id),
    sent_at timestamptz NOT NULL
);
