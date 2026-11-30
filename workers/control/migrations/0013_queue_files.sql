ALTER TABLE jobs ADD COLUMN file_order TEXT;

CREATE TABLE job_file_progress (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    file_id INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    position INTEGER NOT NULL,
    name TEXT NOT NULL,
    posted_at INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    done_bytes INTEGER NOT NULL,
    complete INTEGER,
    PRIMARY KEY (job_id, file_id)
) WITHOUT ROWID;
