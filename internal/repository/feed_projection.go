package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// NotificationFeedRepository handles grouped notification feed items.
type NotificationFeedRepository struct {
	db *sqlx.DB
}

func NewNotificationFeedRepository(db *sqlx.DB) *NotificationFeedRepository {
	return &NotificationFeedRepository{db: db}
}

func visibleAlertTypeClause(startIdx int) (string, []interface{}) {
	types := models.VisibleAlertFeedTypes()
	args := make([]interface{}, 0, len(types))
	placeholders := make([]string, 0, len(types))
	for idx, notifType := range types {
		args = append(args, notifType)
		placeholders = append(placeholders, fmt.Sprintf("$%d", startIdx+idx))
	}
	return " type IN (" + strings.Join(placeholders, ", ") + ")", args
}

func (r *NotificationFeedRepository) AcquireFeedItemGroupLockTx(
	ctx context.Context,
	tx *sqlx.Tx,
	userID uuid.UUID,
	notifType string,
	groupKey string,
) error {
	const query = `
		SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))
	`
	_, err := tx.ExecContext(
		ctx,
		query,
		userID.String(),
		strings.TrimSpace(notifType)+":"+strings.TrimSpace(groupKey),
	)
	return err
}

func (r *NotificationFeedRepository) FindActiveFeedItemForUpdateTx(
	ctx context.Context,
	tx *sqlx.Tx,
	userID uuid.UUID,
	notifType string,
	groupKey string,
	activeAfter time.Time,
) (*models.NotificationFeedItem, error) {
	const query = `
		SELECT id, user_id, type, group_key, latest_notification_id, message_key, headline, snippet, metadata, preview_actors,
		       grouped_count, distinct_actor_count, unread_member_count, is_read, target_type, target_id,
		       last_activity_at, created_at, updated_at
		FROM notification_feed_items
		WHERE user_id = $1
		  AND type = $2
		  AND group_key = $3
		  AND last_activity_at >= $4
		ORDER BY last_activity_at DESC, updated_at DESC
		LIMIT 1
		FOR UPDATE
	`
	var item models.NotificationFeedItem
	if err := tx.GetContext(ctx, &item, query, userID, notifType, groupKey, activeAfter); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &item, nil
}

func (r *NotificationFeedRepository) CreateFeedItemTx(
	ctx context.Context,
	tx *sqlx.Tx,
	item *models.NotificationFeedItem,
) error {
	const query = `
		INSERT INTO notification_feed_items (
			user_id, type, group_key, latest_notification_id, message_key, headline, snippet, metadata, preview_actors,
			grouped_count, distinct_actor_count, unread_member_count, is_read, target_type, target_id,
			last_activity_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9,
			$10, $11, $12, $13, $14, $15,
			$16
		)
		RETURNING id, created_at, updated_at
	`
	if item == nil {
		return errors.New("feed item is required")
	}
	return tx.QueryRowContext(
		ctx,
		query,
		item.UserID,
		item.Type,
		item.GroupKey,
		item.LatestNotificationID,
		item.MessageKey,
		item.Headline,
		item.Snippet,
		item.Metadata,
		item.PreviewActors,
		item.GroupedCount,
		item.DistinctActorCount,
		item.UnreadMemberCount,
		item.IsRead,
		item.TargetType,
		item.TargetID,
		item.LastActivityAt,
	).Scan(&item.ID, &item.CreatedAt, &item.UpdatedAt)
}

func (r *NotificationFeedRepository) UpdateFeedItemTx(
	ctx context.Context,
	tx *sqlx.Tx,
	item *models.NotificationFeedItem,
) error {
	const query = `
		UPDATE notification_feed_items
		SET latest_notification_id = $2,
		    message_key = $3,
		    headline = $4,
		    snippet = $5,
		    metadata = $6,
		    preview_actors = $7,
		    grouped_count = $8,
		    distinct_actor_count = $9,
		    unread_member_count = $10,
		    is_read = $11,
		    target_type = $12,
		    target_id = $13,
		    last_activity_at = $14
		WHERE id = $1
	`
	_, err := tx.ExecContext(
		ctx,
		query,
		item.ID,
		item.LatestNotificationID,
		item.MessageKey,
		item.Headline,
		item.Snippet,
		item.Metadata,
		item.PreviewActors,
		item.GroupedCount,
		item.DistinctActorCount,
		item.UnreadMemberCount,
		item.IsRead,
		item.TargetType,
		item.TargetID,
		item.LastActivityAt,
	)
	return err
}

func (r *NotificationFeedRepository) GetFeedItems(
	ctx context.Context,
	userID uuid.UUID,
	limit, offset int,
	unreadOnly bool,
	typeFilter string,
) ([]models.NotificationFeedItem, bool, error) {
	query := `
		SELECT id, user_id, type, group_key, latest_notification_id, message_key, headline, snippet, metadata, preview_actors,
		       grouped_count, distinct_actor_count, unread_member_count, is_read, target_type, target_id,
		       last_activity_at, created_at, updated_at
		FROM notification_feed_items
		WHERE user_id = $1
	`
	args := []interface{}{userID}
	argIdx := 2

	if unreadOnly {
		query += " AND is_read = FALSE"
	}
	if typeFilter != "" {
		switch typeFilter {
		case models.NotificationFeedFilterComments:
			query += fmt.Sprintf(
				" AND type IN ($%d, $%d, $%d)",
				argIdx,
				argIdx+1,
				argIdx+2,
			)
			args = append(
				args,
				models.NotificationTypeComment,
				models.NotificationTypeMention,
				models.NotificationTypeReply,
			)
			argIdx += 3
		case models.NotificationFeedFilterQuotes:
			query += fmt.Sprintf(
				" AND type IN ($%d, $%d, $%d, $%d)",
				argIdx,
				argIdx+1,
				argIdx+2,
				argIdx+3,
			)
			args = append(
				args,
				models.NotificationTypeNewQuote,
				models.NotificationTypeQuoteAccepted,
				models.NotificationTypeQuoteRejected,
				models.NotificationTypeQuotaRefunded,
			)
			argIdx += 4
		default:
			query += fmt.Sprintf(" AND type = $%d", argIdx)
			args = append(args, typeFilter)
			argIdx++
		}
	} else {
		clause, visibleArgs := visibleAlertTypeClause(argIdx)
		query += " AND" + clause
		args = append(args, visibleArgs...)
		argIdx += len(visibleArgs)
	}

	query += " ORDER BY last_activity_at DESC, updated_at DESC, id DESC LIMIT $" + fmt.Sprintf("%d", argIdx) + " OFFSET $" + fmt.Sprintf("%d", argIdx+1)
	args = append(args, limit+1, offset)

	var items []models.NotificationFeedItem
	if err := r.db.SelectContext(ctx, &items, query, args...); err != nil {
		return nil, false, err
	}
	hasNext := len(items) > limit
	if hasNext {
		items = items[:limit]
	}
	return items, hasNext, nil
}

func (r *NotificationFeedRepository) CountUnreadFeedItems(
	ctx context.Context,
	userID uuid.UUID,
) (int, error) {
	var count int
	clause, args := visibleAlertTypeClause(2)
	query := `
		SELECT COUNT(*)::INT
		FROM notification_feed_items
		WHERE user_id = $1
		  AND is_read = FALSE
		  AND` + clause
	allArgs := append([]interface{}{userID}, args...)
	err := r.db.GetContext(ctx, &count, query, allArgs...)
	return count, err
}

func (r *NotificationFeedRepository) GetFeedItemByID(
	ctx context.Context,
	userID uuid.UUID,
	feedItemID uuid.UUID,
) (*models.NotificationFeedItem, error) {
	const query = `
		SELECT id, user_id, type, group_key, latest_notification_id, message_key, headline, snippet, metadata, preview_actors,
		       grouped_count, distinct_actor_count, unread_member_count, is_read, target_type, target_id,
		       last_activity_at, created_at, updated_at
		FROM notification_feed_items
		WHERE id = $1 AND user_id = $2
		LIMIT 1
	`
	var item models.NotificationFeedItem
	if err := r.db.GetContext(ctx, &item, query, feedItemID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &item, nil
}

func (r *NotificationFeedRepository) HasFeedItems(
	ctx context.Context,
	userID uuid.UUID,
) (bool, error) {
	clause, args := visibleAlertTypeClause(2)
	query := `
		SELECT EXISTS(
			SELECT 1
			FROM notification_feed_items
			WHERE user_id = $1
			  AND` + clause + `
		)
	`
	var exists bool
	allArgs := append([]interface{}{userID}, args...)
	err := r.db.GetContext(ctx, &exists, query, allArgs...)
	return exists, err
}

func (r *NotificationFeedRepository) FeedItemActorExistsTx(
	ctx context.Context,
	tx *sqlx.Tx,
	feedItemID uuid.UUID,
	actorID string,
) (bool, error) {
	trimmed := strings.TrimSpace(actorID)
	if trimmed == "" {
		return false, nil
	}
	const query = `
		SELECT EXISTS(
			SELECT 1
			FROM notifications
			WHERE feed_item_id = $1
			  AND COALESCE(actor_id::text, data->>'actor_user_id') = $2
		)
	`
	var exists bool
	err := tx.GetContext(ctx, &exists, query, feedItemID, trimmed)
	return exists, err
}

func (r *NotificationFeedRepository) MarkFeedItemReadTx(
	ctx context.Context,
	tx *sqlx.Tx,
	feedItemID uuid.UUID,
	userID uuid.UUID,
) error {
	const query = `
		UPDATE notification_feed_items
		SET unread_member_count = 0,
		    is_read = TRUE
		WHERE id = $1
		  AND user_id = $2
	`
	_, err := tx.ExecContext(ctx, query, feedItemID, userID)
	return err
}

func (r *NotificationFeedRepository) MarkAllFeedItemsReadTx(
	ctx context.Context,
	tx *sqlx.Tx,
	userID uuid.UUID,
) (int64, error) {
	clause, args := visibleAlertTypeClause(2)
	query := `
		UPDATE notification_feed_items
		SET unread_member_count = 0,
		    is_read = TRUE
		WHERE user_id = $1
		  AND is_read = FALSE
		  AND` + clause
	allArgs := append([]interface{}{userID}, args...)
	result, err := tx.ExecContext(ctx, query, allArgs...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
