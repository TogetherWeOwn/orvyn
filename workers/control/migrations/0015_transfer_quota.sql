CREATE TABLE server_transfer_daily (
    host TEXT NOT NULL,
    port INTEGER NOT NULL,
    day INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    tried INTEGER NOT NULL,
    failed INTEGER NOT NULL,
    PRIMARY KEY (host, port, day)
) WITHOUT ROWID;

CREATE TABLE server_counters_reset (
    host TEXT NOT NULL,
    port INTEGER NOT NULL,
    day INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    tried INTEGER NOT NULL,
    failed INTEGER NOT NULL,
    PRIMARY KEY (host, port)
) WITHOUT ROWID;

CREATE TABLE server_quota_reset (
    host TEXT NOT NULL,
    port INTEGER NOT NULL,
    month INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    PRIMARY KEY (host, port)
) WITHOUT ROWID;

ALTER TABLE queue_control ADD COLUMN quota_epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN quota_epoch INTEGER NOT NULL DEFAULT 0;
