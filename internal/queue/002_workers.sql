ALTER TABLE jobs
    ADD COLUMN claimed_by text,
    ADD COLUMN claimed_at timestamptz,
    ADD COLUMN finished_at timestamptz;

CREATE INDEX jobs_pending_by_kind
    ON jobs (kind, created_at, id) WHERE status = 'pending';
