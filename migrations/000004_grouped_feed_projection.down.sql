DROP TRIGGER IF EXISTS trigger_notification_feed_items_updated ON notification_feed_items;

DROP INDEX IF EXISTS idx_notification_feed_items_lookup;
DROP INDEX IF EXISTS idx_notification_feed_items_user_unread;
DROP INDEX IF EXISTS idx_notification_feed_items_user_created;
DROP INDEX IF EXISTS idx_notifications_feed_item;

ALTER TABLE notifications
    DROP CONSTRAINT IF EXISTS fk_notifications_feed_item;

DROP TABLE IF EXISTS notification_feed_items;

ALTER TABLE notifications
    DROP COLUMN IF EXISTS feed_item_id;
