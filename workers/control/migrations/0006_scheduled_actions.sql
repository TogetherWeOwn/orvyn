ALTER TABLE queue_control ADD COLUMN scheduled_minute INTEGER NOT NULL DEFAULT -1;
ALTER TABLE queue_control ADD COLUMN schedule_revision_minute INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queue_control ADD COLUMN post_processing_paused INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queue_control ADD COLUMN quota_enabled INTEGER NOT NULL DEFAULT 1;
ALTER TABLE queue_control ADD COLUMN settings_locked INTEGER NOT NULL DEFAULT 0;

CREATE TABLE configuration_backup (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    sealed TEXT NOT NULL,
    created INTEGER NOT NULL
);
