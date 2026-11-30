CREATE TABLE final_uploads (
    job_id TEXT NOT NULL,
    object_key TEXT NOT NULL,
    upload_id TEXT NOT NULL,
    PRIMARY KEY (job_id, object_key),
    FOREIGN KEY (job_id, object_key) REFERENCES final_objects(job_id, object_key) ON DELETE CASCADE
) WITHOUT ROWID;
