CREATE INDEX jobs_quota_history ON jobs(quota_epoch, finished)
WHERE state = 'completed' AND finished IS NOT NULL;
