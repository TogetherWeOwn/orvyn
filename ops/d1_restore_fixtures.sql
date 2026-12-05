INSERT INTO configuration (id, sealed) VALUES (1, 'fixture-settings');

WITH RECURSIVE numbers(n) AS (
    VALUES (1)
    UNION ALL SELECT n + 1 FROM numbers WHERE n < 10000
)
INSERT INTO jobs (id, name, category, priority, bytes, created)
SELECT printf('fixture-%05d', n), printf('Fixture job %05d', n), 'fixture', 0, n, 1700000000
FROM numbers;

UPDATE jobs
SET state = 'completed', phase = 'Completed', done_bytes = bytes, finished = 1700000001;

INSERT INTO final_objects (job_id, object_key)
SELECT id, 'fixture/' || id FROM jobs;
