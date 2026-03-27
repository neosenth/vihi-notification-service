DROP TRIGGER IF EXISTS trigger_notification_threads_updated ON notification_threads;
DROP TRIGGER IF EXISTS trigger_notification_preferences_updated ON notification_preferences;
DROP FUNCTION IF EXISTS get_unread_count(UUID);
DROP FUNCTION IF EXISTS update_updated_at_column();

DROP TABLE IF EXISTS notification_threads;
DROP TABLE IF EXISTS notification_events;
DROP TABLE IF EXISTS notification_preferences;
DROP TABLE IF EXISTS user_devices;
DROP TABLE IF EXISTS notifications;
