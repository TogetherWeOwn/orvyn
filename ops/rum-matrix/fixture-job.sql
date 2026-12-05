-- Apply only to the isolated, migrated fixture database.
INSERT INTO jobs (id, name, category, priority, state, bytes, done_bytes, phase, output, finished)
VALUES ('job-rumproofjob00000000001', 'rumproof-job-title', 'Default', 0, 'completed', 1024, 1024,
        'rumproof-finished', 'rumproof-output', unixepoch());

INSERT INTO job_file_progress (job_id, file_id, attempt, position, name, posted_at, bytes, done_bytes, complete)
VALUES ('job-rumproofjob00000000001', 1, 0, 0, 'rumproof-file.bin', unixepoch(), 1024, 1024, 1);
