-- Revert the persisted notification type value new_service_posting -> new_gig_posting.

UPDATE notification_feed_items
   SET type = 'new_gig_posting'
 WHERE type = 'new_service_posting';

UPDATE notifications
   SET type = 'new_gig_posting'
 WHERE type = 'new_service_posting';
