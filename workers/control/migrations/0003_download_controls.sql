ALTER TABLE queue_control ADD COLUMN speed_limit INTEGER;

ALTER TABLE jobs ADD COLUMN queue_position INTEGER;
ALTER TABLE jobs ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN post_processing INTEGER NOT NULL DEFAULT 3;
ALTER TABLE jobs ADD COLUMN sealed_password TEXT;
ALTER TABLE jobs ADD COLUMN started_at_ms INTEGER;
ALTER TABLE jobs ADD COLUMN output_prefix TEXT;
ALTER TABLE jobs ADD COLUMN download_rate INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN rate_updated_ms INTEGER NOT NULL DEFAULT 0;

CREATE TABLE webhook_deliveries (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    attempt INTEGER NOT NULL,
    hook TEXT NOT NULL,
    sealed TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (job_id, attempt, hook)
) WITHOUT ROWID;
CREATE INDEX webhook_deliveries_due ON webhook_deliveries(next_attempt);
