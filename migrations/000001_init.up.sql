-- Notification Service Database Schema
-- Final reset-ready schema for push delivery and in-app notification projections.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
             RAISE EXCEPTION 'Extension "pgcrypto" is required before running notification init schema as user %.', current_user;
        END IF;
    END IF;
END $$;

CREATE TABLE notifications (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    source_event_id TEXT NOT NULL,
    type VARCHAR(30) NOT NULL,
    title TEXT NOT NULL,
    body TEXT,
    data JSONB DEFAULT '{}',
    actor_id UUID,
    target_type VARCHAR(20),
    target_id UUID,
    feed_item_id UUID,
    priority VARCHAR(10) DEFAULT 'normal',
    is_read BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notifications_user_created ON notifications (user_id, created_at DESC);
CREATE INDEX idx_notifications_user_unread ON notifications (user_id, is_read, created_at DESC) WHERE is_read = FALSE;
CREATE INDEX idx_notifications_type ON notifications (type);
CREATE INDEX idx_notifications_actor ON notifications (actor_id);
CREATE UNIQUE INDEX uq_notifications_user_type_source_event
    ON notifications (user_id, type, source_event_id);

CREATE TABLE user_devices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    fcm_token TEXT NOT NULL UNIQUE,
    device_type VARCHAR(10) NOT NULL,
    device_name TEXT,
    app_version TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    disabled_reason TEXT,
    disabled_at TIMESTAMPTZ,
    last_active_at TIMESTAMPTZ DEFAULT NOW(),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_user_devices_user ON user_devices (user_id);
CREATE INDEX idx_user_devices_token ON user_devices (fcm_token);
CREATE INDEX idx_user_devices_user_active
    ON user_devices (user_id, last_active_at DESC)
    WHERE is_active = TRUE;

CREATE TABLE notification_preferences (
    user_id UUID PRIMARY KEY,
    likes BOOLEAN DEFAULT TRUE,
    comments BOOLEAN DEFAULT TRUE,
    follows BOOLEAN DEFAULT TRUE,
    mentions BOOLEAN DEFAULT TRUE,
    replies BOOLEAN DEFAULT TRUE,
    messages BOOLEAN DEFAULT TRUE,
    video_updates BOOLEAN DEFAULT TRUE,
    marketing BOOLEAN DEFAULT FALSE,
    quiet_hours_start TIME,
    quiet_hours_end TIME,
    locale VARCHAR(10) DEFAULT 'en-IN',
    pause_all BOOLEAN DEFAULT FALSE,
    new_post_notifications BOOLEAN NOT NULL DEFAULT TRUE,
    new_gig_postings BOOLEAN DEFAULT TRUE,
    quote_status_updates BOOLEAN DEFAULT TRUE,
    newsletter BOOLEAN DEFAULT FALSE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_notification_preferences_updated
    BEFORE UPDATE ON notification_preferences
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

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

ALTER TABLE notifications
    ADD CONSTRAINT fk_notifications_feed_item
    FOREIGN KEY (feed_item_id)
    REFERENCES notification_feed_items(id)
    ON DELETE SET NULL;

CREATE INDEX idx_notifications_feed_item
    ON notifications (feed_item_id, created_at DESC);
CREATE INDEX idx_notification_feed_items_user_created
    ON notification_feed_items (user_id, last_activity_at DESC);
CREATE INDEX idx_notification_feed_items_user_unread
    ON notification_feed_items (user_id, is_read, last_activity_at DESC)
    WHERE is_read = FALSE;
CREATE INDEX idx_notification_feed_items_lookup
    ON notification_feed_items (user_id, type, group_key, last_activity_at DESC);
CREATE INDEX idx_notification_feed_items_latest_notification
    ON notification_feed_items (latest_notification_id);

CREATE TRIGGER trigger_notification_feed_items_updated
    BEFORE UPDATE ON notification_feed_items
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE OR REPLACE FUNCTION get_unread_count(p_user_id UUID)
RETURNS INT AS $$
BEGIN
    RETURN (
        SELECT COUNT(*)::INT
        FROM notifications
        WHERE user_id = p_user_id
          AND is_read = FALSE
    );
END;
$$ LANGUAGE plpgsql;
