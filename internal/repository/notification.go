package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// NotificationRepository handles notification data
type NotificationRepository struct {
	db *sqlx.DB
}

// NewNotificationRepository creates a new notification repository
func NewNotificationRepository(db *sqlx.DB) *NotificationRepository {
	return &NotificationRepository{db: db}
}

// CreateNotification creates a new immutable notification row.
// It is idempotent on (user_id, type, source_event_id) and returns whether a row
// was inserted for this call.
func (r *NotificationRepository) CreateNotification(ctx context.Context, notif *models.Notification) (bool, error) {
	if notif == nil {
		return false, errors.New("notification is required")
	}
	if notif.UserID == uuid.Nil {
		return false, errors.New("user_id is required")
	}
	if notif.SourceEventID == "" {
		return false, errors.New("source_event_id is required")
	}
	query := `
		INSERT INTO notifications (
			user_id, source_event_id, type, title, body, data, actor_id, target_type, target_id, priority, is_read
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
		)
		ON CONFLICT (user_id, type, source_event_id) DO NOTHING
		RETURNING id, created_at
	`

	var body sql.NullString
	if notif.Body.Valid {
		body = notif.Body.NullString
	}

	var actorID sql.NullString
	if notif.ActorID.Valid {
		actorID.String = notif.ActorID.UUID.String()
		actorID.Valid = true
	}

	var targetType sql.NullString
	if notif.TargetType.Valid {
		targetType = notif.TargetType.NullString
	}

	var targetID sql.NullString
	if notif.TargetID.Valid {
		targetID.String = notif.TargetID.UUID.String()
		targetID.Valid = true
	}

	dataJSON := json.RawMessage("{}")
	if len(notif.Data) > 0 {
		dataJSON = notif.Data
	}

	err := r.db.QueryRowContext(ctx, query,
		notif.UserID, notif.SourceEventID, notif.Type, notif.Title, body, dataJSON,
		actorID, targetType, targetID, notif.Priority, notif.IsRead,
	).Scan(&notif.ID, &notif.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}

	return true, nil
}

// GetNotifications retrieves notifications for a user
func (r *NotificationRepository) GetNotifications(
	ctx context.Context,
	userID uuid.UUID,
	limit, offset int,
	unreadOnly bool,
	typeFilter string,
) ([]models.Notification, bool, error) {
	query := `
		SELECT id, user_id, source_event_id, type, title, body, data, actor_id, target_type, target_id,
		       priority, is_read, created_at
		FROM notifications
		WHERE user_id = $1
	`
	args := []interface{}{userID}
	argIdx := 2

	if unreadOnly {
		query += " AND is_read = FALSE"
	}

	if typeFilter != "" {
		query += fmt.Sprintf(" AND type = $%d", argIdx)
		args = append(args, typeFilter)
		argIdx++
	} else {
		// Alerts feed excludes direct message and smart-message notifications.
		query += fmt.Sprintf(" AND type <> $%d AND type <> $%d", argIdx, argIdx+1)
		args = append(args, models.NotificationTypeMessage, models.NotificationTypeSmartMessage)
		argIdx += 2
	}

	query += " ORDER BY created_at DESC LIMIT $" + fmt.Sprintf("%d", argIdx) + " OFFSET $" + fmt.Sprintf("%d", argIdx+1)
	args = append(args, limit+1, offset)

	var notifications []models.Notification
	err := r.db.SelectContext(ctx, &notifications, query, args...)
	if err != nil {
		return nil, false, err
	}
	hasNext := len(notifications) > limit
	if hasNext {
		notifications = notifications[:limit]
	}
	return notifications, hasNext, nil
}

// CountNotifications returns total notifications for a user under optional filters.
func (r *NotificationRepository) CountNotifications(
	ctx context.Context,
	userID uuid.UUID,
	unreadOnly bool,
	typeFilter string,
) (int64, error) {
	query := `
		SELECT COUNT(*)
		FROM notifications
		WHERE user_id = $1
	`
	args := []interface{}{userID}
	argIdx := 2

	if unreadOnly {
		query += " AND is_read = FALSE"
	}

	if typeFilter != "" {
		query += fmt.Sprintf(" AND type = $%d", argIdx)
		args = append(args, typeFilter)
	} else {
		// Keep total count aligned with list query behavior.
		query += fmt.Sprintf(" AND type <> $%d AND type <> $%d", argIdx, argIdx+1)
		args = append(args, models.NotificationTypeMessage, models.NotificationTypeSmartMessage)
	}

	var total int64
	if err := r.db.GetContext(ctx, &total, query, args...); err != nil {
		return 0, err
	}
	return total, nil
}

// GetNotificationByID retrieves a single notification owned by a user.
func (r *NotificationRepository) GetNotificationByID(
	ctx context.Context,
	userID uuid.UUID,
	notificationID uuid.UUID,
) (*models.Notification, error) {
	const query = `
		SELECT id, user_id, source_event_id, type, title, body, data, actor_id, target_type, target_id,
		       priority, is_read, created_at
		FROM notifications
		WHERE id = $1 AND user_id = $2
		LIMIT 1
	`
	var notif models.Notification
	if err := r.db.GetContext(ctx, &notif, query, notificationID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &notif, nil
}

// GetUnreadCount returns the unread notification count for a user
func (r *NotificationRepository) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	var count int
	query := `
		SELECT COUNT(*)::INT
		FROM notifications
		WHERE user_id = $1
		  AND is_read = FALSE
		  AND type <> $2
		  AND type <> $3
	`
	err := r.db.GetContext(ctx, &count, query, userID, models.NotificationTypeMessage, models.NotificationTypeSmartMessage)
	return count, err
}

// MarkAsRead marks a notification as read
func (r *NotificationRepository) MarkAsRead(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	query := `
		UPDATE notifications
		SET is_read = TRUE
		WHERE id = $1 AND user_id = $2
	`
	result, err := r.db.ExecContext(ctx, query, notificationID, userID)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return errors.New("notification not found")
	}

	return nil
}

// MarkAllAsRead marks all notifications as read for a user
func (r *NotificationRepository) MarkAllAsRead(ctx context.Context, userID uuid.UUID) (int64, error) {
	query := `
		UPDATE notifications
		SET is_read = TRUE
		WHERE user_id = $1
		  AND is_read = FALSE
		  AND type <> $2
		  AND type <> $3
	`
	result, err := r.db.ExecContext(ctx, query, userID, models.NotificationTypeMessage, models.NotificationTypeSmartMessage)
	if err != nil {
		return 0, err
	}

	return result.RowsAffected()
}

// DeleteNotification deletes a notification
func (r *NotificationRepository) DeleteNotification(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	query := `DELETE FROM notifications WHERE id = $1 AND user_id = $2`
	result, err := r.db.ExecContext(ctx, query, notificationID, userID)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return errors.New("notification not found")
	}

	return nil
}
