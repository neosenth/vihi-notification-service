-- Rollback Notification Service Database Schema

-- Drop functions
DROP FUNCTION IF EXISTS get_unread_count(UUID);
DROP FUNCTION IF EXISTS update_updated_at_column();

-- Drop tables in reverse order
DROP TABLE IF EXISTS notification_preferences;
DROP TABLE IF EXISTS user_devices;
DROP TABLE IF EXISTS notifications;

-- Note: Extensions are not dropped as they may be used by other services

