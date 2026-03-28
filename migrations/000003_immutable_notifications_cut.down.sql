CREATE TABLE IF NOT EXISTS notification_events (
    event_id TEXT NOT NULL,
    viewer_id UUID NOT NULL,
    aggregate_key TEXT NOT NULL,
    kind VARCHAR(40) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, viewer_id)
);

CREATE INDEX IF NOT EXISTS idx_notification_events_viewer_occurred_at
    ON notification_events (viewer_id, occurred_at DESC);

CREATE TABLE IF NOT EXISTS notification_threads (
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

CREATE INDEX IF NOT EXISTS idx_notification_threads_user_updated_at
    ON notification_threads (user_id, updated_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_notification_threads_user_unread
    ON notification_threads (user_id, updated_at DESC, id DESC)
    WHERE is_read = FALSE;

CREATE TRIGGER trigger_notification_threads_updated
    BEFORE UPDATE ON notification_threads
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP INDEX IF EXISTS uq_notifications_user_type_source_event;

ALTER TABLE notifications
    DROP COLUMN IF EXISTS source_event_id;
