ALTER TABLE notification_preferences
    ADD COLUMN IF NOT EXISTS new_post_notifications BOOLEAN NOT NULL DEFAULT TRUE;
