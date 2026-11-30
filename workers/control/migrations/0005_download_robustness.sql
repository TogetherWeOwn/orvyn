ALTER TABLE jobs ADD COLUMN posted_at INTEGER NOT NULL DEFAULT 0;

CREATE TABLE server_stats (
    host TEXT NOT NULL,
    port INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    articles_ok INTEGER NOT NULL,
    articles_missing INTEGER NOT NULL,
    errors INTEGER NOT NULL,
    PRIMARY KEY (host, port)
) WITHOUT ROWID;
