package repository

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

const notificationThreadColumns = `
	id, user_id, aggregate_key, kind, state, title, body, metadata,
	actor_id, actor_username, actor_display_name, actor_avatar_url,
	target_type, target_id, target_parent_id,
	primary_action_type, primary_action_label, primary_action_style, primary_action_deep_link, primary_action_enabled,
	secondary_action_type, secondary_action_label, secondary_action_style, secondary_action_deep_link, secondary_action_enabled,
	conversation_id, gig_id, quote_id, video_id,
	is_read, thread_version, created_at, updated_at
`

type NotificationActionRecord struct {
	Type     string
	Label    string
	Style    string
	DeepLink string
	Enabled  bool
}

type NotificationThread struct {
	ID                      uuid.UUID             `db:"id"`
	UserID                  uuid.UUID             `db:"user_id"`
	AggregateKey            string                `db:"aggregate_key"`
	Kind                    string                `db:"kind"`
	State                   string                `db:"state"`
	Title                   string                `db:"title"`
	Body                    string                `db:"body"`
	Metadata                json.RawMessage       `db:"metadata"`
	ActorID                 basemodels.NullUUID   `db:"actor_id"`
	ActorUsername           basemodels.NullString `db:"actor_username"`
	ActorDisplayName        basemodels.NullString `db:"actor_display_name"`
	ActorAvatarURL          basemodels.NullString `db:"actor_avatar_url"`
	TargetType              string                `db:"target_type"`
	TargetID                string                `db:"target_id"`
	TargetParentID          basemodels.NullString `db:"target_parent_id"`
	PrimaryActionType       basemodels.NullString `db:"primary_action_type"`
	PrimaryActionLabel      basemodels.NullString `db:"primary_action_label"`
	PrimaryActionStyle      basemodels.NullString `db:"primary_action_style"`
	PrimaryActionDeepLink   basemodels.NullString `db:"primary_action_deep_link"`
	PrimaryActionEnabled    bool                  `db:"primary_action_enabled"`
	SecondaryActionType     basemodels.NullString `db:"secondary_action_type"`
	SecondaryActionLabel    basemodels.NullString `db:"secondary_action_label"`
	SecondaryActionStyle    basemodels.NullString `db:"secondary_action_style"`
	SecondaryActionDeepLink basemodels.NullString `db:"secondary_action_deep_link"`
	SecondaryActionEnabled  bool                  `db:"secondary_action_enabled"`
	ConversationID          basemodels.NullUUID   `db:"conversation_id"`
	GigID                   basemodels.NullUUID   `db:"gig_id"`
	QuoteID                 basemodels.NullUUID   `db:"quote_id"`
	VideoID                 basemodels.NullUUID   `db:"video_id"`
	IsRead                  bool                  `db:"is_read"`
	ThreadVersion           int64                 `db:"thread_version"`
	CreatedAt               time.Time             `db:"created_at"`
	UpdatedAt               time.Time             `db:"updated_at"`
}

type Cursor struct {
	UpdatedAt time.Time
	ID        uuid.UUID
}

type ThreadRepository struct {
	db *sqlx.DB
}

type threadExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
	sqlx.ExtContext
}

type namedThreadExecutor interface {
	GetContext(ctx context.Context, dest any, query string, args ...any) error
}

func NewThreadRepository(db *sqlx.DB) *ThreadRepository {
	return &ThreadRepository{db: db}
}

func (r *ThreadRepository) StoreEvent(
	ctx context.Context,
	eventID string,
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	payload map[string]string,
	occurredAt time.Time,
) (bool, error) {
	return r.storeEvent(ctx, r.db, eventID, userID, aggregateKey, kind, payload, occurredAt)
}

func (r *ThreadRepository) storeEvent(
	ctx context.Context,
	exec threadExecutor,
	eventID string,
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	payload map[string]string,
	occurredAt time.Time,
) (bool, error) {
	if strings.TrimSpace(eventID) == "" {
		return true, nil
	}
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}
	if payload == nil {
		payload = map[string]string{}
	}
	encodedPayload, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	const query = `
		INSERT INTO notification_events (event_id, viewer_id, aggregate_key, kind, payload, occurred_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (event_id, viewer_id) DO NOTHING
	`
	result, err := exec.ExecContext(ctx, query, eventID, userID, aggregateKey, kind, encodedPayload, occurredAt)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (r *ThreadRepository) UpsertThread(ctx context.Context, thread *NotificationThread) (*NotificationThread, error) {
	return r.upsertThread(ctx, r.db, thread)
}

func (r *ThreadRepository) upsertThread(
	ctx context.Context,
	exec threadExecutor,
	thread *NotificationThread,
) (*NotificationThread, error) {
	if thread == nil {
		return nil, errors.New("thread is required")
	}
	if thread.ID == uuid.Nil {
		thread.ID = uuid.New()
	}
	if thread.Metadata == nil {
		thread.Metadata = json.RawMessage(`{}`)
	}
	query := `
		INSERT INTO notification_threads (
			id, user_id, aggregate_key, kind, state, title, body, metadata,
			actor_id, actor_username, actor_display_name, actor_avatar_url,
			target_type, target_id, target_parent_id,
			primary_action_type, primary_action_label, primary_action_style, primary_action_deep_link, primary_action_enabled,
			secondary_action_type, secondary_action_label, secondary_action_style, secondary_action_deep_link, secondary_action_enabled,
			conversation_id, gig_id, quote_id, video_id,
			is_read, created_at, updated_at
		) VALUES (
			:id, :user_id, :aggregate_key, :kind, :state, :title, :body, :metadata,
			:actor_id, :actor_username, :actor_display_name, :actor_avatar_url,
			:target_type, :target_id, :target_parent_id,
			:primary_action_type, :primary_action_label, :primary_action_style, :primary_action_deep_link, :primary_action_enabled,
			:secondary_action_type, :secondary_action_label, :secondary_action_style, :secondary_action_deep_link, :secondary_action_enabled,
			:conversation_id, :gig_id, :quote_id, :video_id,
			:is_read, NOW(), NOW()
		)
		ON CONFLICT (user_id, aggregate_key) DO UPDATE SET
			kind = EXCLUDED.kind,
			state = EXCLUDED.state,
			title = EXCLUDED.title,
			body = EXCLUDED.body,
			metadata = EXCLUDED.metadata,
			actor_id = EXCLUDED.actor_id,
			actor_username = EXCLUDED.actor_username,
			actor_display_name = EXCLUDED.actor_display_name,
			actor_avatar_url = EXCLUDED.actor_avatar_url,
			target_type = EXCLUDED.target_type,
			target_id = EXCLUDED.target_id,
			target_parent_id = EXCLUDED.target_parent_id,
			primary_action_type = EXCLUDED.primary_action_type,
			primary_action_label = EXCLUDED.primary_action_label,
			primary_action_style = EXCLUDED.primary_action_style,
			primary_action_deep_link = EXCLUDED.primary_action_deep_link,
			primary_action_enabled = EXCLUDED.primary_action_enabled,
			secondary_action_type = EXCLUDED.secondary_action_type,
			secondary_action_label = EXCLUDED.secondary_action_label,
			secondary_action_style = EXCLUDED.secondary_action_style,
			secondary_action_deep_link = EXCLUDED.secondary_action_deep_link,
			secondary_action_enabled = EXCLUDED.secondary_action_enabled,
			conversation_id = EXCLUDED.conversation_id,
			gig_id = EXCLUDED.gig_id,
			quote_id = EXCLUDED.quote_id,
			video_id = EXCLUDED.video_id,
			is_read = EXCLUDED.is_read,
			thread_version = notification_threads.thread_version + 1,
			updated_at = NOW()
		RETURNING ` + notificationThreadColumns

	return queryNamedThread(ctx, exec, query, map[string]any{
		"id":                         thread.ID,
		"user_id":                    thread.UserID,
		"aggregate_key":              thread.AggregateKey,
		"kind":                       thread.Kind,
		"state":                      thread.State,
		"title":                      thread.Title,
		"body":                       thread.Body,
		"metadata":                   thread.Metadata,
		"actor_id":                   nullableUUIDValue(thread.ActorID),
		"actor_username":             nullableStringValue(thread.ActorUsername),
		"actor_display_name":         nullableStringValue(thread.ActorDisplayName),
		"actor_avatar_url":           nullableStringValue(thread.ActorAvatarURL),
		"target_type":                thread.TargetType,
		"target_id":                  thread.TargetID,
		"target_parent_id":           nullableStringValue(thread.TargetParentID),
		"primary_action_type":        nullableStringValue(thread.PrimaryActionType),
		"primary_action_label":       nullableStringValue(thread.PrimaryActionLabel),
		"primary_action_style":       nullableStringValue(thread.PrimaryActionStyle),
		"primary_action_deep_link":   nullableStringValue(thread.PrimaryActionDeepLink),
		"primary_action_enabled":     thread.PrimaryActionEnabled,
		"secondary_action_type":      nullableStringValue(thread.SecondaryActionType),
		"secondary_action_label":     nullableStringValue(thread.SecondaryActionLabel),
		"secondary_action_style":     nullableStringValue(thread.SecondaryActionStyle),
		"secondary_action_deep_link": nullableStringValue(thread.SecondaryActionDeepLink),
		"secondary_action_enabled":   thread.SecondaryActionEnabled,
		"conversation_id":            nullableUUIDValue(thread.ConversationID),
		"gig_id":                     nullableUUIDValue(thread.GigID),
		"quote_id":                   nullableUUIDValue(thread.QuoteID),
		"video_id":                   nullableUUIDValue(thread.VideoID),
		"is_read":                    thread.IsRead,
	})
}

func (r *ThreadRepository) GetThreadByID(ctx context.Context, userID, notificationID uuid.UUID) (*NotificationThread, error) {
	return r.getThreadByID(ctx, r.db, userID, notificationID)
}

func (r *ThreadRepository) getThreadByID(
	ctx context.Context,
	exec threadExecutor,
	userID, notificationID uuid.UUID,
) (*NotificationThread, error) {
	const query = `SELECT ` + notificationThreadColumns + ` FROM notification_threads WHERE user_id = $1 AND id = $2 LIMIT 1`
	var thread NotificationThread
	if err := exec.GetContext(ctx, &thread, query, userID, notificationID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &thread, nil
}

func (r *ThreadRepository) GetThreadByAggregateKey(ctx context.Context, userID uuid.UUID, aggregateKey string) (*NotificationThread, error) {
	return r.getThreadByAggregateKey(ctx, r.db, userID, aggregateKey)
}

func (r *ThreadRepository) getThreadByAggregateKey(
	ctx context.Context,
	exec threadExecutor,
	userID uuid.UUID,
	aggregateKey string,
) (*NotificationThread, error) {
	const query = `SELECT ` + notificationThreadColumns + ` FROM notification_threads WHERE user_id = $1 AND aggregate_key = $2 LIMIT 1`
	var thread NotificationThread
	if err := exec.GetContext(ctx, &thread, query, userID, aggregateKey); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &thread, nil
}

func (r *ThreadRepository) DeleteThread(ctx context.Context, userID uuid.UUID, aggregateKey string) (*NotificationThread, error) {
	return r.deleteThread(ctx, r.db, userID, aggregateKey)
}

func (r *ThreadRepository) deleteThread(
	ctx context.Context,
	exec threadExecutor,
	userID uuid.UUID,
	aggregateKey string,
) (*NotificationThread, error) {
	query := `
		WITH deleted AS (
			DELETE FROM notification_threads
			WHERE user_id = $1 AND aggregate_key = $2
			RETURNING ` + notificationThreadColumns + `
		)
		SELECT ` + notificationThreadColumns + ` FROM deleted
	`
	var thread NotificationThread
	if err := exec.GetContext(ctx, &thread, query, userID, aggregateKey); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &thread, nil
}

func (r *ThreadRepository) StoreAndUpsertThread(
	ctx context.Context,
	eventID string,
	thread *NotificationThread,
	payload map[string]string,
	occurredAt time.Time,
) (*NotificationThread, bool, error) {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	stored, err := r.storeEvent(ctx, tx, eventID, thread.UserID, thread.AggregateKey, thread.Kind, payload, occurredAt)
	if err != nil {
		return nil, false, err
	}
	if !stored {
		existing, getErr := r.getThreadByAggregateKey(ctx, tx, thread.UserID, thread.AggregateKey)
		if getErr != nil {
			return nil, false, getErr
		}
		if err := tx.Commit(); err != nil {
			return nil, false, err
		}
		return existing, false, nil
	}

	projected, err := r.upsertThread(ctx, tx, thread)
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return projected, true, nil
}

func (r *ThreadRepository) StoreAndDeleteThread(
	ctx context.Context,
	eventID string,
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	payload map[string]string,
	occurredAt time.Time,
) (*NotificationThread, bool, error) {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	stored, err := r.storeEvent(ctx, tx, eventID, userID, aggregateKey, kind, payload, occurredAt)
	if err != nil {
		return nil, false, err
	}
	if !stored {
		if err := tx.Commit(); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}

	deleted, err := r.deleteThread(ctx, tx, userID, aggregateKey)
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return deleted, true, nil
}

func (r *ThreadRepository) ListThreads(
	ctx context.Context,
	userID uuid.UUID,
	limit int,
	cursor *Cursor,
	unreadOnly bool,
	kindFilter string,
) ([]NotificationThread, error) {
	query := `SELECT ` + notificationThreadColumns + ` FROM notification_threads WHERE user_id = $1`
	args := []any{userID}
	argIdx := 2

	if unreadOnly {
		query += ` AND is_read = FALSE`
	}
	if strings.TrimSpace(kindFilter) != "" {
		query += fmt.Sprintf(` AND kind = $%d`, argIdx)
		args = append(args, strings.TrimSpace(kindFilter))
		argIdx++
	}
	if cursor != nil {
		query += fmt.Sprintf(` AND (updated_at < $%d OR (updated_at = $%d AND id < $%d))`, argIdx, argIdx, argIdx+1)
		args = append(args, cursor.UpdatedAt.UTC(), cursor.ID)
		argIdx += 2
	}
	query += fmt.Sprintf(` ORDER BY updated_at DESC, id DESC LIMIT $%d`, argIdx)
	args = append(args, limit)

	var threads []NotificationThread
	if err := r.db.SelectContext(ctx, &threads, query, args...); err != nil {
		return nil, err
	}
	return threads, nil
}

func (r *ThreadRepository) CountUnread(ctx context.Context, userID uuid.UUID, kindFilter string) (int, error) {
	query := `SELECT COUNT(*)::INT FROM notification_threads WHERE user_id = $1 AND is_read = FALSE`
	args := []any{userID}
	if strings.TrimSpace(kindFilter) != "" {
		query += ` AND kind = $2`
		args = append(args, strings.TrimSpace(kindFilter))
	}
	var count int
	if err := r.db.GetContext(ctx, &count, query, args...); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *ThreadRepository) MarkRead(ctx context.Context, userID, notificationID uuid.UUID) (*NotificationThread, error) {
	query := `
		UPDATE notification_threads
		SET is_read = TRUE, thread_version = thread_version + 1
		WHERE user_id = $1 AND id = $2 AND is_read = FALSE
		RETURNING ` + notificationThreadColumns
	var thread NotificationThread
	if err := r.db.GetContext(ctx, &thread, query, userID, notificationID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &thread, nil
}

func (r *ThreadRepository) MarkAllRead(ctx context.Context, userID uuid.UUID) (int64, error) {
	const query = `
		UPDATE notification_threads
		SET is_read = TRUE, thread_version = thread_version + 1
		WHERE user_id = $1 AND is_read = FALSE
	`
	result, err := r.db.ExecContext(ctx, query, userID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func EncodeCursor(updatedAt time.Time, id uuid.UUID) string {
	payload := fmt.Sprintf("%d|%s", updatedAt.UTC().UnixNano(), id.String())
	return base64.RawURLEncoding.EncodeToString([]byte(payload))
}

func DecodeCursor(raw string) (*Cursor, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(string(decoded), "|")
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid cursor format")
	}
	unixNano, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return nil, err
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return nil, err
	}
	return &Cursor{
		UpdatedAt: time.Unix(0, unixNano).UTC(),
		ID:        id,
	}, nil
}

func nullableStringValue(value basemodels.NullString) any {
	if !value.Valid {
		return nil
	}
	return value.String
}

func nullableUUIDValue(value basemodels.NullUUID) any {
	if !value.Valid {
		return nil
	}
	return value.UUID
}

func queryNamedThread(ctx context.Context, exec namedThreadExecutor, query string, arg any) (*NotificationThread, error) {
	escapedQuery := escapePostgresCasts(query)
	bound, args, err := sqlx.BindNamed(sqlx.DOLLAR, escapedQuery, arg)
	if err != nil {
		return nil, err
	}
	bound = restorePostgresCasts(bound)
	if hasUnboundNamedParams(bound) {
		return nil, fmt.Errorf("named parameter binding incomplete")
	}
	var out NotificationThread
	if err := exec.GetContext(ctx, &out, bound, args...); err != nil {
		return nil, err
	}
	return &out, nil
}

const postgresCastSentinel = "__POSTGRES_CAST__"

func escapePostgresCasts(query string) string {
	return strings.ReplaceAll(query, "::", postgresCastSentinel)
}

func restorePostgresCasts(query string) string {
	return strings.ReplaceAll(query, postgresCastSentinel, "::")
}

func hasUnboundNamedParams(query string) bool {
	inSingleQuote := false
	inDoubleQuote := false
	inLineComment := false
	inBlockComment := false
	for i := 0; i < len(query); i++ {
		if inLineComment {
			if query[i] == '\n' {
				inLineComment = false
			}
			continue
		}
		if inBlockComment {
			if query[i] == '*' && i+1 < len(query) && query[i+1] == '/' {
				inBlockComment = false
				i++
			}
			continue
		}
		if inSingleQuote {
			if query[i] == '\'' {
				if i+1 < len(query) && query[i+1] == '\'' {
					i++
					continue
				}
				inSingleQuote = false
			}
			continue
		}
		if inDoubleQuote {
			if query[i] == '"' {
				if i+1 < len(query) && query[i+1] == '"' {
					i++
					continue
				}
				inDoubleQuote = false
			}
			continue
		}
		if query[i] == '-' && i+1 < len(query) && query[i+1] == '-' {
			inLineComment = true
			i++
			continue
		}
		if query[i] == '/' && i+1 < len(query) && query[i+1] == '*' {
			inBlockComment = true
			i++
			continue
		}
		if query[i] == '\'' {
			inSingleQuote = true
			continue
		}
		if query[i] == '"' {
			inDoubleQuote = true
			continue
		}
		if query[i] != ':' || i+1 >= len(query) {
			continue
		}
		if query[i+1] == ':' {
			i++
			continue
		}
		if isNamedParamChar(query[i+1], true) {
			return true
		}
	}
	return false
}

func isNamedParamChar(ch byte, first bool) bool {
	if ch == '_' {
		return true
	}
	if ch >= 'a' && ch <= 'z' {
		return true
	}
	if ch >= 'A' && ch <= 'Z' {
		return true
	}
	return !first && ch >= '0' && ch <= '9'
}
