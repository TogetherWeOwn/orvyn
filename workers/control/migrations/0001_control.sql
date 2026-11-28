CREATE TABLE configuration (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    sealed TEXT NOT NULL
);

CREATE TABLE queue_control (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    paused INTEGER NOT NULL CHECK (paused IN (0, 1))
);
INSERT INTO queue_control VALUES (1, 0);

CREATE TABLE jobs (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    category TEXT NOT NULL,
    priority INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued'
        CHECK (state IN ('ingesting', 'queued', 'active', 'paused', 'cancelling', 'completed', 'failed', 'deleted')),
    running INTEGER NOT NULL DEFAULT 0 CHECK (running IN (0, 1)),
    started INTEGER NOT NULL DEFAULT 0 CHECK (started IN (0, 1)),
    cleanup INTEGER NOT NULL DEFAULT 0 CHECK (cleanup IN (0, 1)),
    hidden INTEGER NOT NULL DEFAULT 0 CHECK (hidden IN (0, 1)),
    bytes INTEGER NOT NULL,
    done_bytes INTEGER NOT NULL DEFAULT 0,
    phase TEXT NOT NULL DEFAULT 'Waiting',
    failure TEXT,
    output TEXT,
    snapshot TEXT,
    created INTEGER NOT NULL DEFAULT (unixepoch()),
    finished INTEGER
);
CREATE INDEX queue_order ON jobs(state, priority DESC, sequence);
CREATE INDEX history_order ON jobs(finished DESC, sequence DESC) WHERE finished IS NOT NULL;
CREATE UNIQUE INDEX running_slot ON jobs(running) WHERE running = 1;
CREATE INDEX cleanup_queue ON jobs(cleanup) WHERE cleanup = 1;

CREATE TABLE job_audit (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL REFERENCES jobs(id),
    state TEXT NOT NULL,
    phase TEXT NOT NULL,
    at INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX audit_job ON job_audit(job_id, sequence);

CREATE TRIGGER job_created AFTER INSERT ON jobs BEGIN
    INSERT INTO job_audit(job_id, state, phase) VALUES (NEW.id, NEW.state, NEW.phase);
END;
CREATE TRIGGER job_changed AFTER UPDATE OF state, phase ON jobs
WHEN OLD.state <> NEW.state OR OLD.phase <> NEW.phase BEGIN
    INSERT INTO job_audit(job_id, state, phase) VALUES (NEW.id, NEW.state, NEW.phase);
END;

CREATE TABLE staging_uploads (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    object_key TEXT NOT NULL,
    upload_id TEXT,
    PRIMARY KEY (job_id, object_key)
) WITHOUT ROWID;

CREATE TABLE final_objects (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    object_key TEXT NOT NULL,
    PRIMARY KEY (job_id, object_key)
) WITHOUT ROWID;
