CREATE TABLE benchmark_uploads (
    object_key TEXT PRIMARY KEY,
    upload_id TEXT NOT NULL,
    started_ms INTEGER NOT NULL
) WITHOUT ROWID;
