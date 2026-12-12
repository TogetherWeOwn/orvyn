ALTER TABLE job_file_progress ADD COLUMN rollback_checkpoint TEXT;

CREATE TRIGGER checkpoint_rollback AFTER UPDATE OF position ON job_file_progress
WHEN OLD.checkpoint_version = 1 AND NEW.checkpoint_version = 1
 AND (OLD.rollback_checkpoint IS NULL OR NEW.attempt <> OLD.attempt)
 AND json_valid(NEW.download_checkpoint)
 AND json_type(NEW.download_checkpoint, '$.checksum') IS NULL
 AND json_type(NEW.download_checkpoint, '$.tail') IS NULL
 AND json_type(NEW.download_checkpoint, '$.receipt') = 'object'
BEGIN
    UPDATE job_file_progress
    SET checkpoint_version = CASE WHEN NEW.attempt = OLD.attempt THEN 1 ELSE 0 END,
        rollback_checkpoint = CASE WHEN NEW.attempt = OLD.attempt THEN OLD.download_checkpoint END
    WHERE job_id = NEW.job_id AND file_id = NEW.file_id;
END;

CREATE TRIGGER clear_rollback_checkpoint AFTER UPDATE OF download_checkpoint ON job_file_progress
WHEN NEW.download_checkpoint IS NULL AND OLD.rollback_checkpoint IS NOT NULL
BEGIN
    UPDATE job_file_progress SET rollback_checkpoint = NULL
    WHERE job_id = NEW.job_id AND file_id = NEW.file_id;
END;
