ALTER TABLE jobs ADD COLUMN history_removed INTEGER NOT NULL DEFAULT 0 CHECK (history_removed IN (0, 1));
ALTER TABLE jobs ADD COLUMN publication_destination TEXT;
ALTER TABLE jobs ADD COLUMN remove_output_after INTEGER;

CREATE INDEX history_output_cleanup ON jobs(remove_output_after, sequence)
    WHERE remove_output_after IS NOT NULL;

CREATE TABLE completed_objects (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    object_key TEXT NOT NULL,
    PRIMARY KEY (job_id, object_key)
) WITHOUT ROWID;
