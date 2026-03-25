DROP INDEX IF EXISTS idx_user_devices_user_active;

ALTER TABLE user_devices
    DROP COLUMN IF EXISTS disabled_at,
    DROP COLUMN IF EXISTS disabled_reason,
    DROP COLUMN IF EXISTS is_active;
