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
    INSERT OR IGNORE INTO completed_objects (job_id, object_key)
    SELECT job_id, object_key FROM folder_objects WHERE job_id = NEW.id AND NEW.state = 'completed'
        AND NEW.output IS NOT NULL AND NEW.publication_destination IS NOT NULL;
    INSERT OR IGNORE INTO final_objects (job_id, object_key)
    SELECT job_id, object_key FROM folder_objects WHERE job_id = NEW.id AND NEW.state <> 'completed';
    INSERT OR IGNORE INTO final_uploads (job_id, object_key, upload_id)
    SELECT job_id, object_key, upload_id FROM folder_objects
    WHERE job_id = NEW.id AND NEW.state <> 'completed' AND upload_id IS NOT NULL;
    DELETE FROM folder_objects WHERE job_id = NEW.id;
END;
