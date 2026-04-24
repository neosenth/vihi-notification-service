DROP TRIGGER IF EXISTS trigger_notification_feed_items_updated ON notification_feed_items;
DROP TRIGGER IF EXISTS trigger_notification_preferences_updated ON notification_preferences;
DROP FUNCTION IF EXISTS get_unread_count(UUID);
DROP FUNCTION IF EXISTS update_updated_at_column();

ALTER TABLE IF EXISTS notifications DROP CONSTRAINT IF EXISTS fk_notifications_feed_item;
DROP TABLE IF EXISTS notification_feed_items;
DROP TABLE IF EXISTS notification_preferences;
DROP TABLE IF EXISTS user_devices;
DROP TABLE IF EXISTS notifications;
