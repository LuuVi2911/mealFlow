ALTER TABLE indexing_jobs DROP CONSTRAINT indexing_job_status_check;
ALTER TABLE indexing_jobs ADD COLUMN lease_token uuid, ADD COLUMN lease_until timestamptz, ADD COLUMN completed_at timestamptz;
ALTER TABLE indexing_jobs ADD CONSTRAINT indexing_job_status_check CHECK (
    (status='PENDING' AND lease_token IS NULL AND lease_until IS NULL AND completed_at IS NULL) OR
    (status='LEASED' AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND completed_at IS NULL) OR
    (status='DONE' AND lease_token IS NULL AND lease_until IS NULL AND completed_at IS NOT NULL)
);
CREATE INDEX indexing_expired_lease_idx ON indexing_jobs(lease_until,id) WHERE status='LEASED';
