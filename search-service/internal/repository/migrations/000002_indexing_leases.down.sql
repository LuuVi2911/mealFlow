DROP INDEX indexing_expired_lease_idx;
ALTER TABLE indexing_jobs DROP CONSTRAINT indexing_job_status_check;
UPDATE indexing_jobs SET status='PENDING';
ALTER TABLE indexing_jobs DROP COLUMN lease_token, DROP COLUMN lease_until, DROP COLUMN completed_at;
ALTER TABLE indexing_jobs ADD CONSTRAINT indexing_job_status_check CHECK(status='PENDING');
