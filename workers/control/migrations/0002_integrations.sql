ALTER TABLE jobs ADD COLUMN fingerprint TEXT;
CREATE UNIQUE INDEX jobs_fingerprint ON jobs(fingerprint)
WHERE fingerprint IS NOT NULL AND state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed');

CREATE TABLE feed_poll (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_poll INTEGER NOT NULL
);
INSERT INTO feed_poll VALUES (1, 0);

CREATE TABLE feed_items (
    feed TEXT NOT NULL,
    item TEXT NOT NULL,
    seen INTEGER NOT NULL DEFAULT (unixepoch()),
    retry_after INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (feed, item)
) WITHOUT ROWID;
CREATE INDEX feed_items_expiration ON feed_items(seen);

CREATE TABLE notification_outbox (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    hook TEXT NOT NULL,
    sealed TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (job_id, hook)
) WITHOUT ROWID;
CREATE INDEX notification_due ON notification_outbox(next_attempt);
