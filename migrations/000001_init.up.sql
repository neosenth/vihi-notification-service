-- Notification Service Database Schema (TimescaleDB)
-- Handles push notifications and in-app notifications

-- Enable required extensions
-- Enable required extensions (conditional based on permission)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_user WHERE usename = current_user AND usesuper = true) THEN
        CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
        CREATE EXTENSION IF NOT EXISTS "timescaledb";
    ELSE
        -- Verify uuid-ossp
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'uuid-ossp') THEN
             RAISE NOTICE 'Extension "uuid-ossp" not found and user % does not have permissions to create it.', current_user;
        END IF;
        -- Verify timescaledb
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
             RAISE NOTICE 'Extension "timescaledb" not found and user % does not have permissions to create it.', current_user;
        END IF;
    END IF;
END $$;

-- ============================================================================
-- NOTIFICATIONS (HYPERTABLE)
-- ============================================================================

-- Notifications table (hypertable for time-series data)
CREATE TABLE notifications (
    id UUID DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    type VARCHAR(30) NOT NULL,
    title TEXT NOT NULL,
    body TEXT,
    data JSONB DEFAULT '{}',
    actor_id UUID,              -- User who triggered notification
    target_type VARCHAR(20),    -- 'video', 'comment', 'user', 'message'
    target_id UUID,
    priority VARCHAR(10) DEFAULT 'normal',  -- 'low', 'normal', 'high'
    is_read BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    PRIMARY KEY (id, created_at)
);

-- Create hypertable partitioned by time (if_not_exists avoids failure on re-run)
SELECT create_hypertable('notifications', 'created_at', if_not_exists => TRUE);

-- Retention policy: 90 days (optional; may require superuser or fail on some TimescaleDB versions)
DO $$
BEGIN
  PERFORM add_retention_policy('notifications', INTERVAL '90 days', if_not_exists => TRUE);
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'add_retention_policy skipped: %', SQLERRM;
END $$;

-- Compression policy: compress chunks older than 7 days (optional; may fail if already exists or no permission)
DO $$
BEGIN
  PERFORM add_compression_policy('notifications', INTERVAL '7 days');
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'add_compression_policy skipped: %', SQLERRM;
END $$;

-- Indexes
CREATE INDEX idx_notifications_user_created ON notifications (user_id, created_at DESC);
CREATE INDEX idx_notifications_user_unread ON notifications (user_id, is_read, created_at DESC) WHERE is_read = FALSE;
CREATE INDEX idx_notifications_type ON notifications (type);
CREATE INDEX idx_notifications_actor ON notifications (actor_id);

-- ============================================================================
-- USER DEVICES (FCM TOKENS)
-- ============================================================================

-- User devices for FCM push notifications
CREATE TABLE user_devices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    fcm_token TEXT NOT NULL UNIQUE,
    device_type VARCHAR(10) NOT NULL,  -- 'ios', 'android', 'web'
    device_name TEXT,
    app_version TEXT,
    last_active_at TIMESTAMPTZ DEFAULT NOW(),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_user_devices_user ON user_devices (user_id);
CREATE INDEX idx_user_devices_token ON user_devices (fcm_token);

-- ============================================================================
-- NOTIFICATION PREFERENCES
-- ============================================================================

-- User notification preferences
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
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================================
-- HELPER FUNCTIONS
-- ============================================================================

-- Function to update timestamps
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply update trigger
CREATE TRIGGER trigger_notification_preferences_updated
    BEFORE UPDATE ON notification_preferences
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Function to get unread count for a user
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

