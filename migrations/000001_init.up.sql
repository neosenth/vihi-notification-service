-- Notification Service Database Schema
-- Final reset-ready schema for push delivery and in-app notification projections.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS pgcrypto;
        CREATE EXTENSION IF NOT EXISTS timescaledb;
    ELSE
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
             RAISE NOTICE 'Extension "pgcrypto" not found and user % does not have permissions to create it.', current_user;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
             RAISE NOTICE 'TimescaleDB extension "timescaledb" not found and user % does not have permissions to create it.', current_user;
        END IF;
    END IF;
END $$;

CREATE TABLE notifications (
    id UUID DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    type VARCHAR(30) NOT NULL,
    title TEXT NOT NULL,
    body TEXT,
    data JSONB DEFAULT '{}',
    actor_id UUID,
    target_type VARCHAR(20),
    target_id UUID,
    priority VARCHAR(10) DEFAULT 'normal',
    is_read BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
);

SELECT create_hypertable('notifications', 'created_at', if_not_exists => TRUE);

CREATE INDEX idx_notifications_user_created ON notifications (user_id, created_at DESC);
CREATE INDEX idx_notifications_user_unread ON notifications (user_id, is_read, created_at DESC) WHERE is_read = FALSE;
CREATE INDEX idx_notifications_type ON notifications (type);
CREATE INDEX idx_notifications_actor ON notifications (actor_id);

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
    locale VARCHAR(10) DEFAULT 'en',
    pause_all BOOLEAN DEFAULT FALSE,
    new_gig_postings BOOLEAN DEFAULT TRUE,
    quote_status_updates BOOLEAN DEFAULT TRUE,
    newsletter BOOLEAN DEFAULT FALSE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE notification_events (
    event_id TEXT NOT NULL,
    viewer_id UUID NOT NULL,
    aggregate_key TEXT NOT NULL,
    kind VARCHAR(40) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, viewer_id)
);

CREATE INDEX idx_notification_events_viewer_occurred_at
    ON notification_events (viewer_id, occurred_at DESC);

CREATE TABLE notification_threads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    aggregate_key TEXT NOT NULL,
    kind VARCHAR(40) NOT NULL,
    state VARCHAR(30) NOT NULL DEFAULT 'info',
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    metadata JSONB NOT NULL DEFAULT '{}',
    actor_id UUID,
    actor_username TEXT,
    actor_display_name TEXT,
    actor_avatar_url TEXT,
    target_type VARCHAR(30) NOT NULL DEFAULT 'system',
    target_id TEXT NOT NULL DEFAULT '',
    target_parent_id TEXT,
    primary_action_type VARCHAR(40),
    primary_action_label TEXT,
    primary_action_style VARCHAR(20),
    primary_action_deep_link TEXT,
    primary_action_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    secondary_action_type VARCHAR(40),
    secondary_action_label TEXT,
    secondary_action_style VARCHAR(20),
    secondary_action_deep_link TEXT,
    secondary_action_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    conversation_id UUID,
    gig_id UUID,
    quote_id UUID,
    video_id UUID,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    thread_version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_notification_threads_user_aggregate UNIQUE (user_id, aggregate_key)
);

CREATE INDEX idx_notification_threads_user_updated_at
    ON notification_threads (user_id, updated_at DESC, id DESC);
CREATE INDEX idx_notification_threads_user_unread
    ON notification_threads (user_id, updated_at DESC, id DESC)
    WHERE is_read = FALSE;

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

CREATE TRIGGER trigger_notification_threads_updated
    BEFORE UPDATE ON notification_threads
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
