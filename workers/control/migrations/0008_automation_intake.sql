ALTER TABLE feed_items ADD COLUMN title TEXT;
ALTER TABLE feed_items ADD COLUMN outcome TEXT;
CREATE INDEX feed_items_activity ON feed_items(feed, seen DESC, item) WHERE outcome IS NOT NULL;

CREATE TABLE inbox_scan (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    prefix TEXT NOT NULL DEFAULT '',
    cursor TEXT,
    next_scan INTEGER NOT NULL DEFAULT 0,
    lease INTEGER NOT NULL DEFAULT 0
);
INSERT INTO inbox_scan (id) VALUES (1);

CREATE TABLE inbox_ignored (id TEXT PRIMARY KEY) WITHOUT ROWID;
