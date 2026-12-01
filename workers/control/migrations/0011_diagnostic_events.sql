CREATE TABLE diagnostic_events (
    minute INTEGER NOT NULL,
    event TEXT NOT NULL,
    status INTEGER NOT NULL,
    elapsed_ms INTEGER NOT NULL,
    hits INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (minute, event, status)
);
