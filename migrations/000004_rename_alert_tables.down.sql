ALTER TRIGGER trigger_notification_threads_updated ON notification_threads
    RENAME TO trigger_alert_threads_updated;

ALTER INDEX IF EXISTS idx_notification_threads_user_unread
    RENAME TO idx_alert_threads_user_unread;

ALTER INDEX IF EXISTS idx_notification_threads_user_updated_at
    RENAME TO idx_alert_threads_user_updated_at;

ALTER TABLE IF EXISTS notification_threads
    RENAME CONSTRAINT uq_notification_threads_user_aggregate TO uq_alert_threads_user_aggregate;

ALTER TABLE IF EXISTS notification_threads
    RENAME TO alert_threads;

ALTER INDEX IF EXISTS idx_notification_events_viewer_occurred_at
    RENAME TO idx_alert_events_viewer_occurred_at;

ALTER TABLE IF EXISTS notification_events
    RENAME TO alert_events;
