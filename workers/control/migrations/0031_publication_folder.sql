-- The folder that the current attempt publishes to. Its number ends the name, so nothing else writes
-- there. An older version does not know the column: it publishes to the folder in output_prefix.
ALTER TABLE jobs ADD COLUMN folder TEXT;
ALTER TABLE jobs ADD COLUMN folder_number INTEGER NOT NULL DEFAULT 1;

-- The files in that folder. An older version's cleanup deletes every file in final_objects, and it
-- can go on after the job has started again. It does not know this table.
CREATE TABLE folder_objects (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    object_key TEXT NOT NULL,
    upload_id TEXT,
    PRIMARY KEY (job_id, object_key)
) WITHOUT ROWID;

-- Not zero once the file was removed. A late write can still bring the file back.
ALTER TABLE final_objects ADD COLUMN removed INTEGER NOT NULL DEFAULT 0;

-- Set once this version started the job again. From then on an older version cannot complete it.
ALTER TABLE jobs ADD COLUMN restarted INTEGER NOT NULL DEFAULT 0;

-- The last attempt whose end this version recorded. An older version records an end without it.
ALTER TABLE jobs ADD COLUMN ended_attempt INTEGER;

-- An older version can start an attempt too, so the database gives each attempt its number.
CREATE TRIGGER attempt_folder AFTER UPDATE OF attempt ON jobs WHEN NEW.attempt <> OLD.attempt
BEGIN
    UPDATE jobs SET folder = NULL, folder_number = folder_number + 1 WHERE id = NEW.id;
END;

-- When the job leaves the folder or its run is over, the files go where every version looks for
-- them. That is completed_objects if the job is done, and final_objects if they must be removed.
CREATE TRIGGER folder_left AFTER UPDATE OF folder_number, cleanup ON jobs
WHEN NEW.folder_number <> OLD.folder_number OR NEW.cleanup > OLD.cleanup
BEGIN
    -- An older version's record names no attempt, so a late one can be about an attempt that this
    -- version replaced. It counts only if its files are in the folder of the current attempt.
    UPDATE jobs SET state = 'failed', phase = 'Starting again', output = NULL, output_prefix = NULL,
        benchmark_download_bytes = NULL,
        failure = 'A newer version started this job again. Retry it on that version'
    WHERE id = NEW.id AND state = 'completed' AND running = 1 AND cleanup = 1 AND restarted = 1
        AND ended_attempt IS NOT attempt
        AND NOT coalesce(substr(output, -length(folder) - 1) = '/' || folder, 0);
    -- Older versions show the folder in output_prefix, or the one in output without it.
    UPDATE jobs SET output_prefix = NULL
    WHERE id = NEW.id AND state = 'completed' AND output_prefix = '/failed/' || id;
    INSERT OR IGNORE INTO completed_objects (job_id, object_key)
    SELECT job_id, object_key FROM folder_objects JOIN jobs ON jobs.id = job_id
    WHERE job_id = NEW.id AND state = 'completed' AND output IS NOT NULL
        AND publication_destination IS NOT NULL;
    INSERT OR IGNORE INTO final_objects (job_id, object_key)
    SELECT job_id, object_key FROM folder_objects JOIN jobs ON jobs.id = job_id
    WHERE job_id = NEW.id AND state <> 'completed';
    INSERT OR IGNORE INTO final_uploads (job_id, object_key, upload_id)
    SELECT job_id, object_key, upload_id FROM folder_objects JOIN jobs ON jobs.id = job_id
    WHERE job_id = NEW.id AND state <> 'completed' AND upload_id IS NOT NULL;
    DELETE FROM folder_objects WHERE job_id = NEW.id;
END;

-- The failed prefix stops an older version from publishing files of this job, in its own folder or
-- in the current one. A cleanup of that version can outlive its step and clear the prefix, so the
-- database puts it back until the job leaves the folder or its run is over.
CREATE TRIGGER folder_fence AFTER UPDATE OF output_prefix ON jobs
WHEN OLD.output_prefix = '/failed/' || OLD.id AND NEW.output_prefix IS NULL
    AND NEW.attempt = OLD.attempt AND NEW.folder_number = OLD.folder_number AND NEW.cleanup = 0
BEGIN
    UPDATE jobs SET output_prefix = OLD.output_prefix WHERE id = NEW.id;
END;

-- The statement that ends a cleanup names no attempt either. A late one must not end a job that has
-- started again.
CREATE TRIGGER finished_job BEFORE UPDATE OF finished ON jobs
WHEN OLD.finished IS NULL AND NEW.finished IS NOT NULL
    AND NEW.state NOT IN ('completed', 'failed', 'deleted')
BEGIN
    SELECT RAISE(ABORT, 'the job has started again');
END;
