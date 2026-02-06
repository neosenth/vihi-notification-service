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

// CreateNotification creates a new notification
func (r *NotificationRepository) CreateNotification(ctx context.Context, notif *models.Notification) error {
	query := `
		INSERT INTO notifications (
			user_id, type, title, body, data, actor_id, target_type, target_id, priority, is_read
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10
		)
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
		notif.UserID, notif.Type, notif.Title, body, dataJSON,
		actorID, targetType, targetID, notif.Priority, notif.IsRead,
	).Scan(&notif.ID, &notif.CreatedAt)

	return err
}

// GetNotifications retrieves notifications for a user
func (r *NotificationRepository) GetNotifications(
	ctx context.Context,
	userID uuid.UUID,
	limit, offset int,
	unreadOnly bool,
	typeFilter string,
) ([]models.Notification, error) {
	query := `
		SELECT id, user_id, type, title, body, data, actor_id, target_type, target_id,
		       priority, is_read, created_at
		FROM notifications
		WHERE user_id = $1
	`
	args := []interface{}{userID}
	argIdx := 2

	if unreadOnly {
		query += fmt.Sprintf(" AND is_read = FALSE")
	}

	if typeFilter != "" {
		query += fmt.Sprintf(" AND type = $%d", argIdx)
		args = append(args, typeFilter)
		argIdx++
	}

	query += " ORDER BY created_at DESC LIMIT $" + fmt.Sprintf("%d", argIdx) + " OFFSET $" + fmt.Sprintf("%d", argIdx+1)
	args = append(args, limit, offset)

	var notifications []models.Notification
	err := r.db.SelectContext(ctx, &notifications, query, args...)
	return notifications, err
}

// GetUnreadCount returns the unread notification count for a user
func (r *NotificationRepository) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	var count int
	query := `SELECT get_unread_count($1)`
	err := r.db.GetContext(ctx, &count, query, userID)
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
		WHERE user_id = $1 AND is_read = FALSE
	`
	result, err := r.db.ExecContext(ctx, query, userID)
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
