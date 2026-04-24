package repository

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/locale"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// PreferencesRepository handles notification preferences
type PreferencesRepository struct {
	db *sqlx.DB
}

// NewPreferencesRepository creates a new preferences repository
func NewPreferencesRepository(db *sqlx.DB) *PreferencesRepository {
	return &PreferencesRepository{db: db}
}

// GetPreferences retrieves user preferences
func (r *PreferencesRepository) GetPreferences(ctx context.Context, userID uuid.UUID) (*models.NotificationPreferences, error) {
	var prefs models.NotificationPreferences
	query := `
		SELECT user_id, likes, comments, follows, mentions, replies, messages,
		       video_updates, marketing, quiet_hours_start, quiet_hours_end, locale,
		       pause_all, new_gig_postings, new_post_notifications, quote_status_updates, newsletter, updated_at
		FROM notification_preferences
		WHERE user_id = $1
	`
	err := r.db.GetContext(ctx, &prefs, query, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return r.defaultPreferences(userID), nil
		}
		return nil, err
	}
	return &prefs, nil
}

func (r *PreferencesRepository) defaultPreferences(userID uuid.UUID) *models.NotificationPreferences {
	return &models.NotificationPreferences{
		UserID:               userID,
		Likes:                true,
		Comments:             true,
		Follows:              true,
		Mentions:             true,
		Replies:              true,
		Messages:             true,
		VideoUpdates:         true,
		Marketing:            false,
		Locale:               locale.Default,
		PauseAll:             false,
		NewGigPostings:       true,
		NewPostNotifications: true,
		QuoteStatusUpdates:   true,
		Newsletter:           false,
		UpdatedAt:            time.Time{},
	}
}

// UpdatePreferences updates user preferences
func (r *PreferencesRepository) UpdatePreferences(ctx context.Context, prefs *models.NotificationPreferences) error {
	prefs.Locale = locale.Normalize(prefs.Locale, locale.Default)
	query := `
		INSERT INTO notification_preferences (
			user_id, likes, comments, follows, mentions, replies, messages,
			video_updates, marketing, quiet_hours_start, quiet_hours_end, locale,
			pause_all, new_gig_postings, new_post_notifications, quote_status_updates, newsletter
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17
		)
		ON CONFLICT (user_id) DO UPDATE SET
			likes = EXCLUDED.likes,
			comments = EXCLUDED.comments,
			follows = EXCLUDED.follows,
			mentions = EXCLUDED.mentions,
			replies = EXCLUDED.replies,
			messages = EXCLUDED.messages,
			video_updates = EXCLUDED.video_updates,
			marketing = EXCLUDED.marketing,
			quiet_hours_start = EXCLUDED.quiet_hours_start,
			quiet_hours_end = EXCLUDED.quiet_hours_end,
			locale = EXCLUDED.locale,
			pause_all = EXCLUDED.pause_all,
			new_gig_postings = EXCLUDED.new_gig_postings,
			new_post_notifications = EXCLUDED.new_post_notifications,
			quote_status_updates = EXCLUDED.quote_status_updates,
			newsletter = EXCLUDED.newsletter,
			updated_at = NOW()
	`

	var quietStart sql.NullString
	if prefs.QuietHoursStart.Valid {
		quietStart.String = prefs.QuietHoursStart.String
		quietStart.Valid = true
	}

	var quietEnd sql.NullString
	if prefs.QuietHoursEnd.Valid {
		quietEnd.String = prefs.QuietHoursEnd.String
		quietEnd.Valid = true
	}

	_, err := r.db.ExecContext(ctx, query,
		prefs.UserID, prefs.Likes, prefs.Comments, prefs.Follows, prefs.Mentions,
		prefs.Replies, prefs.Messages, prefs.VideoUpdates, prefs.Marketing,
		quietStart, quietEnd, prefs.Locale, prefs.PauseAll, prefs.NewGigPostings, prefs.NewPostNotifications,
		prefs.QuoteStatusUpdates, prefs.Newsletter,
	)

	if err == nil {
		prefs.UpdatedAt = time.Now()
	}

	return err
}

func preferenceEnabledForNotificationType(
	prefs *models.NotificationPreferences,
	notificationType string,
) bool {
	if prefs == nil {
		return true
	}
	if prefs.PauseAll {
		return false
	}

	switch notificationType {
	case models.NotificationTypeLike:
		return prefs.Likes
	case models.NotificationTypeComment:
		return prefs.Comments
	case models.NotificationTypeFollow:
		return prefs.Follows
	case models.NotificationTypeMention:
		return prefs.Mentions
	case models.NotificationTypeReply:
		return prefs.Replies
	case models.NotificationTypeMessage:
		return prefs.Messages
	case models.NotificationTypeVideoReady,
		models.NotificationTypeMilestone,
		models.NotificationTypeTrending:
		return prefs.VideoUpdates
	case models.NotificationTypeNewGigPosting:
		return prefs.NewGigPostings
	case models.NotificationTypeNewPost:
		return prefs.NewPostNotifications
	case models.NotificationTypeNewQuote,
		models.NotificationTypeQuoteAccepted,
		models.NotificationTypeQuoteRejected,
		models.NotificationTypeHired,
		models.NotificationTypeGigCompleted,
		models.NotificationTypeGigCancelled,
		models.NotificationTypeQuotaRefunded,
		models.NotificationTypeSmartMessage:
		return prefs.QuoteStatusUpdates
	case models.NotificationTypeMarketing:
		return prefs.Marketing
	case models.NotificationTypeNewsletter:
		return prefs.Newsletter
	default:
		return true
	}
}

// ShouldSendNotification checks if notification should be sent based on preferences
func (r *PreferencesRepository) ShouldSendNotification(
	ctx context.Context,
	userID uuid.UUID,
	notificationType string,
) (bool, error) {
	prefs, err := r.GetPreferences(ctx, userID)
	if err != nil {
		return false, err
	}
	return preferenceEnabledForNotificationType(prefs, notificationType), nil
}
