-- The folder that the current attempt publishes to. Its number ends the name, so nothing else writes
-- there. An older version does not know the column: it publishes to the folder in output_prefix.
ALTER TABLE jobs ADD COLUMN folder TEXT;
ALTER TABLE jobs ADD COLUMN folder_number INTEGER NOT NULL DEFAULT 1;

-- The number of the folder that has the file. NULL is a file of an older version, and a negative
-- number is a file that was removed.
ALTER TABLE final_objects ADD COLUMN folder_number INTEGER;

-- An older version can start an attempt too, so the database gives each attempt its number.
CREATE TRIGGER attempt_folder AFTER UPDATE OF attempt ON jobs WHEN NEW.attempt <> OLD.attempt
BEGIN
    UPDATE jobs SET folder = NULL, folder_number = folder_number + 1 WHERE id = NEW.id;
END;
