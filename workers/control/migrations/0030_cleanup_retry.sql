ALTER TABLE jobs ADD COLUMN cleanup_after INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN quota_charged_at INTEGER;

CREATE INDEX jobs_quota_charged ON jobs(quota_epoch, quota_charged_at)
WHERE quota_charged_at IS NOT NULL;
