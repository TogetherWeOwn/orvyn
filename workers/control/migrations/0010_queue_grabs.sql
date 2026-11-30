ALTER TABLE queue_control ADD COLUMN pause_until INTEGER;

ALTER TABLE jobs ADD COLUMN grab_payload TEXT;
ALTER TABLE jobs ADD COLUMN grab_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN grab_after INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN grab_index_key TEXT;
ALTER TABLE jobs ADD COLUMN history_pinned INTEGER NOT NULL DEFAULT 0;

CREATE INDEX due_queue_grabs ON jobs(grab_after, sequence)
WHERE state = 'ingesting' AND hidden = 0 AND grab_payload IS NOT NULL;

CREATE INDEX duplicate_job_names ON jobs(name COLLATE NOCASE)
WHERE state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed');
