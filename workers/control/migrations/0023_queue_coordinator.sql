ALTER TABLE queue_control ADD COLUMN coordinator TEXT;
ALTER TABLE queue_control ADD COLUMN coordinator_since INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queue_control ADD COLUMN previous_coordinator TEXT;
