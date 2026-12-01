CREATE TABLE job_stage_receipts (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    attempt INTEGER NOT NULL,
    stage TEXT NOT NULL,
    steps INTEGER NOT NULL DEFAULT 0,
    failed_steps INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    wall_ms INTEGER NOT NULL DEFAULT 0,
    d1_queries INTEGER NOT NULL DEFAULT 0,
    service_calls INTEGER NOT NULL DEFAULT 0,
    wire_bytes INTEGER NOT NULL DEFAULT 0,
    wire_ms INTEGER NOT NULL DEFAULT 0,
    first_ms INTEGER NOT NULL,
    last_ms INTEGER NOT NULL,
    first_output_ms INTEGER,
    PRIMARY KEY (job_id, attempt, stage)
) WITHOUT ROWID;
