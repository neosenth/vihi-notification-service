ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS feed_item_id UUID;

CREATE TABLE IF NOT EXISTS notification_feed_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    type VARCHAR(30) NOT NULL,
    group_key TEXT NOT NULL,
    latest_notification_id UUID NOT NULL REFERENCES notifications(id) ON DELETE CASCADE,
    message_key TEXT NOT NULL,
    headline TEXT NOT NULL DEFAULT '',
    snippet TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    preview_actors JSONB NOT NULL DEFAULT '[]',
    grouped_count INT NOT NULL DEFAULT 1,
    distinct_actor_count INT NOT NULL DEFAULT 0,
    unread_member_count INT NOT NULL DEFAULT 1,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    target_type VARCHAR(20),
    target_id UUID,
    last_activity_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.table_constraints
        WHERE constraint_name = 'fk_notifications_feed_item'
          AND table_name = 'notifications'
    ) THEN
        ALTER TABLE notifications
            ADD CONSTRAINT fk_notifications_feed_item
            FOREIGN KEY (feed_item_id)
            REFERENCES notification_feed_items(id)
            ON DELETE SET NULL;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_notifications_feed_item
    ON notifications (feed_item_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_notification_feed_items_user_created
    ON notification_feed_items (user_id, last_activity_at DESC);

CREATE INDEX IF NOT EXISTS idx_notification_feed_items_user_unread
    ON notification_feed_items (user_id, is_read, last_activity_at DESC)
    WHERE is_read = FALSE;

CREATE INDEX IF NOT EXISTS idx_notification_feed_items_lookup
    ON notification_feed_items (user_id, type, group_key, last_activity_at DESC);

CREATE TRIGGER trigger_notification_feed_items_updated
    BEFORE UPDATE ON notification_feed_items
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
