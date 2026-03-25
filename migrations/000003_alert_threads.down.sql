DROP TRIGGER IF EXISTS trigger_alert_threads_updated ON alert_threads;
DROP INDEX IF EXISTS idx_alert_threads_user_unread;
DROP INDEX IF EXISTS idx_alert_threads_user_updated_at;
DROP TABLE IF EXISTS alert_threads;
DROP INDEX IF EXISTS idx_alert_events_viewer_occurred_at;
DROP TABLE IF EXISTS alert_events;
