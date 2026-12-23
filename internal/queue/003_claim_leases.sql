ALTER TABLE jobs
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN available_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN last_error text;

-- Existing pending jobs retain their ordering and are ready immediately.
UPDATE jobs SET available_at = created_at;
-- An interrupted pre-lease worker cannot renew its old claim.
UPDATE jobs SET attempts = 1, lease_expires_at = CURRENT_TIMESTAMP WHERE status = 'running';
UPDATE jobs SET attempts = 1 WHERE status IN ('succeeded', 'failed');

DROP INDEX jobs_pending_by_kind;
CREATE INDEX jobs_pending_by_kind
    ON jobs (kind, available_at, created_at, id) WHERE status = 'pending';
CREATE INDEX jobs_running_by_expiration
    ON jobs (kind, lease_expires_at, id) WHERE status = 'running';
