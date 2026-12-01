ALTER TABLE jobs ADD COLUMN media_key TEXT;
ALTER TABLE jobs ADD COLUMN media_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN media_duplicate INTEGER NOT NULL DEFAULT 0;
CREATE INDEX jobs_media_identity ON jobs(media_key, media_revision)
    WHERE media_key <> '';
CREATE INDEX jobs_media_unindexed ON jobs(sequence)
    WHERE media_key IS NULL AND grab_payload IS NULL AND state NOT IN ('failed', 'deleted');
