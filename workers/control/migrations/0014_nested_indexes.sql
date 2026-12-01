ALTER TABLE jobs ADD COLUMN nested_parent TEXT;
CREATE INDEX jobs_nested_intake ON jobs(nested_parent) WHERE state = 'ingesting' AND nested_parent IS NOT NULL;
