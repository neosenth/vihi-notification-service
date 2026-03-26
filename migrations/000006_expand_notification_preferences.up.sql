ALTER TABLE notification_preferences
ADD COLUMN IF NOT EXISTS pause_all BOOLEAN DEFAULT FALSE,
ADD COLUMN IF NOT EXISTS new_job_postings BOOLEAN DEFAULT TRUE,
ADD COLUMN IF NOT EXISTS bid_status_updates BOOLEAN DEFAULT TRUE,
ADD COLUMN IF NOT EXISTS newsletter BOOLEAN DEFAULT FALSE;

UPDATE notification_preferences
SET
    pause_all = COALESCE(pause_all, FALSE),
    new_job_postings = COALESCE(new_job_postings, TRUE),
    bid_status_updates = COALESCE(bid_status_updates, TRUE),
    newsletter = COALESCE(newsletter, FALSE);
