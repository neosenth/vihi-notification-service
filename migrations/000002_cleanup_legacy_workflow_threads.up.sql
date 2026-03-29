DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_name = 'notification_threads'
    ) THEN
        DELETE FROM notification_threads
        WHERE kind IN (
            'gig_hired',
            'gig_completed',
            'gig_cancelled',
            'gig_rating',
            'smart_gig'
        );
    END IF;
END $$;
