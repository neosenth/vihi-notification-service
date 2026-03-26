ALTER TABLE notification_preferences
DROP COLUMN IF EXISTS newsletter,
DROP COLUMN IF EXISTS bid_status_updates,
DROP COLUMN IF EXISTS new_job_postings,
DROP COLUMN IF EXISTS pause_all;
