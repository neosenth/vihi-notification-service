-- Rename the persisted notification type value new_gig_posting -> new_service_posting.
-- The gig marketplace was removed; the fan-out "new gig nearby" notification is gone
-- and the surviving service-posting notification type was renamed in code.
-- The `type` column is a free-form VARCHAR (no CHECK/enum), so this simply repoints
-- any rows persisted under the old value to the new one.

UPDATE notifications
   SET type = 'new_service_posting'
 WHERE type = 'new_gig_posting';

UPDATE notification_feed_items
   SET type = 'new_service_posting'
 WHERE type = 'new_gig_posting';
