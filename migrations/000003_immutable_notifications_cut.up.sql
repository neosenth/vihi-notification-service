ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS source_event_id TEXT;

UPDATE notifications
SET source_event_id = COALESCE(NULLIF(data->>'event_id', ''), id::text)
WHERE source_event_id IS NULL
   OR source_event_id = '';

ALTER TABLE notifications
    ALTER COLUMN source_event_id SET NOT NULL;

CREATE INDEX IF NOT EXISTS idx_notifications_user_type_source_event
    ON notifications (user_id, type, source_event_id);

DELETE FROM notifications
WHERE type NOT IN ('message', 'smart_message');

DROP TRIGGER IF EXISTS trigger_notification_threads_updated ON notification_threads;
DROP TABLE IF EXISTS notification_threads;
DROP TABLE IF EXISTS notification_events;
