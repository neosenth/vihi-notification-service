ALTER TABLE IF EXISTS alert_events
    RENAME TO notification_events;

ALTER INDEX IF EXISTS idx_alert_events_viewer_occurred_at
    RENAME TO idx_notification_events_viewer_occurred_at;

ALTER TABLE IF EXISTS alert_threads
    RENAME TO notification_threads;

ALTER TABLE IF EXISTS notification_threads
    RENAME CONSTRAINT uq_alert_threads_user_aggregate TO uq_notification_threads_user_aggregate;

ALTER INDEX IF EXISTS idx_alert_threads_user_updated_at
    RENAME TO idx_notification_threads_user_updated_at;

ALTER INDEX IF EXISTS idx_alert_threads_user_unread
    RENAME TO idx_notification_threads_user_unread;

ALTER TRIGGER trigger_alert_threads_updated ON notification_threads
    RENAME TO trigger_notification_threads_updated;
