DELETE FROM notification_threads
WHERE kind IN (
  'gig_hired',
  'gig_completed',
  'gig_cancelled',
  'gig_rating',
  'gig_happy_code',
  'smart_gig'
);
