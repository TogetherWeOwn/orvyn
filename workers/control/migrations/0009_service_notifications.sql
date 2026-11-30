CREATE TABLE service_notifications (
    sequence INTEGER PRIMARY KEY,
    id TEXT NOT NULL,
    target TEXT NOT NULL,
    message TEXT NOT NULL,
    sealed TEXT NOT NULL,
    priority INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt INTEGER NOT NULL DEFAULT (unixepoch()),
    finished INTEGER NOT NULL DEFAULT 0,
    UNIQUE(id, target)
);
CREATE INDEX service_notifications_due ON service_notifications(next_attempt, sequence) WHERE finished = 0;
CREATE INDEX service_notifications_expiry ON service_notifications(finished) WHERE finished > 0;

CREATE TABLE notification_observation (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    revision INTEGER NOT NULL DEFAULT 0,
    paused INTEGER NOT NULL DEFAULT 0,
    busy INTEGER NOT NULL DEFAULT 0,
    quota INTEGER NOT NULL DEFAULT 0,
    no_providers INTEGER NOT NULL DEFAULT 0
);
INSERT INTO notification_observation (id) VALUES (1);

CREATE TABLE dismissed_warnings (
    id TEXT PRIMARY KEY,
    created INTEGER NOT NULL DEFAULT (unixepoch())
) WITHOUT ROWID;
CREATE INDEX dismissed_warnings_expiry ON dismissed_warnings(created);
