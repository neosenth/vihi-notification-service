package consumer

import (
	"context"
	"fmt"
	"strings"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"google.golang.org/protobuf/encoding/protojson"
)

type ChatSmartProjectionFilter struct {
	GigID              uuid.UUID
	ConversationID     uuid.UUID
	WorkflowInstanceID uuid.UUID
	ProjectionKey      string
	From               time.Time
	To                 time.Time
	Limit              int
}

type ChatSmartProjectionSnapshot struct {
	ViewerID           string    `db:"viewer_id"`
	SenderID           string    `db:"sender_id"`
	ConversationID     string    `db:"conversation_id"`
	WorkflowInstanceID string    `db:"workflow_instance_id"`
	SmartProjectionKey string    `db:"smart_projection_key"`
	SmartVersion       int64     `db:"smart_version"`
	GigID              string    `db:"gig_id"`
	SmartCardJSON      string    `db:"smart_card_json"`
	UpdatedAt          time.Time `db:"updated_at"`
}

type chatProjectionSource interface {
	ListChatSmartProjectionSnapshots(ctx context.Context, filter ChatSmartProjectionFilter) ([]*ChatSmartProjectionSnapshot, error)
}

type ChatProjectionSQLSource struct {
	db *sqlx.DB
}

func NewChatProjectionSQLSource(db *sqlx.DB) *ChatProjectionSQLSource {
	return &ChatProjectionSQLSource{db: db}
}

func (s *ChatProjectionSQLSource) ListChatSmartProjectionSnapshots(ctx context.Context, filter ChatSmartProjectionFilter) ([]*ChatSmartProjectionSnapshot, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("chat projection source is not configured")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 250
	}
	if limit > 5000 {
		limit = 5000
	}

	const query = `
		WITH candidate_messages AS (
			SELECT
				cp.user_id AS viewer_id,
				m.sender_id,
				m.conversation_id::text AS conversation_id,
				COALESCE(m.workflow_instance_id::text, '') AS workflow_instance_id,
				COALESCE(m.smart_projection_key, '') AS smart_projection_key,
				COALESCE(m.gig_id, '') AS gig_id,
				COALESCE(m.smart_card::text, '') AS smart_card_json,
				COALESCE(m.smart_version, 0) AS smart_version,
				m.updated_at,
				ROW_NUMBER() OVER (
					PARTITION BY cp.user_id, m.conversation_id, m.smart_projection_key
					ORDER BY COALESCE(m.smart_version, 0) DESC, m.updated_at DESC, m.created_at DESC
				) AS rn
			FROM messages m
			JOIN conversation_participants cp ON cp.conversation_id = m.conversation_id
			WHERE m.message_type = 'MESSAGE_TYPE_SMART'
			  AND m.is_deleted = FALSE
			  AND m.smart_projection_key IS NOT NULL
			  AND (
				(m.visible_to_user_id IS NOT NULL AND cp.user_id = m.visible_to_user_id)
				OR
				(m.visible_to_user_id IS NULL AND cp.user_id <> m.sender_id)
			  )
			  AND ($1::uuid IS NULL OR m.gig_id = $1::text)
			  AND ($2::uuid IS NULL OR m.conversation_id = $2::uuid)
			  AND ($3::uuid IS NULL OR m.workflow_instance_id = $3::uuid)
			  AND ($4::text = '' OR m.smart_projection_key = $4::text)
			  AND ($5::timestamptz IS NULL OR m.updated_at >= $5::timestamptz)
			  AND ($6::timestamptz IS NULL OR m.updated_at <= $6::timestamptz)
		)
		SELECT
			viewer_id,
			sender_id,
			conversation_id,
			workflow_instance_id,
			smart_projection_key,
			gig_id,
			smart_card_json,
			smart_version,
			updated_at
		FROM candidate_messages
		WHERE rn = 1
		ORDER BY updated_at DESC
		LIMIT $7
	`

	var snapshots []*ChatSmartProjectionSnapshot
	if err := s.db.SelectContext(
		ctx,
		&snapshots,
		query,
		nullableUUIDArg(filter.GigID),
		nullableUUIDArg(filter.ConversationID),
		nullableUUIDArg(filter.WorkflowInstanceID),
		strings.TrimSpace(filter.ProjectionKey),
		nullableTimeArg(filter.From),
		nullableTimeArg(filter.To),
		limit,
	); err != nil {
		return nil, fmt.Errorf("list chat smart projection snapshots: %w", err)
	}
	return snapshots, nil
}

type ChatProjectionReconciler struct {
	source     chatProjectionSource
	feed       threadFeedService
	userClient userLookupClient
}

func NewChatProjectionReconciler(source chatProjectionSource, feed threadFeedService, userClient userLookupClient) *ChatProjectionReconciler {
	return &ChatProjectionReconciler{
		source:     source,
		feed:       feed,
		userClient: userClient,
	}
}

func (r *ChatProjectionReconciler) ReconcileSmartGigThreads(ctx context.Context, filter ChatSmartProjectionFilter) (*ProjectionReconcileResult, error) {
	if r == nil || r.source == nil {
		return nil, fmt.Errorf("chat projection reconciler source is not configured")
	}
	if r.feed == nil {
		return nil, fmt.Errorf("chat projection reconciler feed is not configured")
	}

	snapshots, err := r.source.ListChatSmartProjectionSnapshots(ctx, filter)
	if err != nil {
		return nil, err
	}

	result := &ProjectionReconcileResult{MatchedQuotes: len(snapshots)}
	summaries := map[uuid.UUID]*userclient.UserSummary{}
	for _, snapshot := range snapshots {
		if snapshot == nil {
			continue
		}
		applied, err := r.reconcileSmartSnapshot(ctx, snapshot, summaries)
		if err != nil {
			return result, err
		}
		if applied {
			result.Upserts++
		}
	}
	return result, nil
}

func (r *ChatProjectionReconciler) reconcileSmartSnapshot(
	ctx context.Context,
	snapshot *ChatSmartProjectionSnapshot,
	summaries map[uuid.UUID]*userclient.UserSummary,
) (bool, error) {
	viewerID, err := uuid.Parse(strings.TrimSpace(snapshot.ViewerID))
	if err != nil {
		return false, nil
	}

	cardJSON := strings.TrimSpace(snapshot.SmartCardJSON)
	if cardJSON == "" {
		return false, nil
	}
	card := &gigv1.WorkflowCard{}
	if err := protojson.Unmarshal([]byte(cardJSON), card); err != nil {
		return false, nil
	}

	senderID, _ := uuid.Parse(strings.TrimSpace(snapshot.SenderID))
	senderSummary := r.lookupUserSummary(ctx, summaries, senderID)
	actorName, actorUsername, actorAvatarURL := summaryFields(senderSummary)

	data := map[string]string{
		"type":            "smart_message",
		"message_preview": smartCardPreview(card),
	}
	if conversationID := strings.TrimSpace(snapshot.ConversationID); conversationID != "" {
		data["conversation_id"] = conversationID
	}
	if gigID := firstNonEmpty(strings.TrimSpace(snapshot.GigID), strings.TrimSpace(card.GetGigId())); gigID != "" {
		data["gig_id"] = gigID
	}
	if actorName != "" {
		data["actor_display_name"] = actorName
	}
	if actorUsername != "" {
		data["actor_username"] = actorUsername
	}
	if actorAvatarURL != "" {
		data["actor_avatar_url"] = actorAvatarURL
	}
	applyWorkflowCardNotificationData(data, cardJSON)

	state := notificationprojector.StateInfo
	if normalizedState := sanitizeNotificationState(data["interaction_state"]); normalizedState != "" {
		state = normalizedState
	} else if normalizedState := workflowNotificationState(data["workflow_state"]); normalizedState != "" {
		state = normalizedState
	}

	aggregateKey := notificationprojector.SmartGigAggregateKey(
		viewerID.String(),
		firstNonEmpty(strings.TrimSpace(snapshot.SmartProjectionKey), strings.TrimSpace(snapshot.WorkflowInstanceID), strings.TrimSpace(snapshot.ConversationID)),
	)

	title := withActorOrFallback(actorName, "New update from %s", "New update")
	body := data["message_preview"]
	if strings.TrimSpace(body) == "" {
		body = "sent an update"
	}

	thread := buildNotificationThread(
		viewerID,
		aggregateKey,
		notificationprojector.KindSmartGig,
		state,
		title,
		body,
		data,
		senderID,
		actorName,
		actorUsername,
		actorAvatarURL,
		notificationprojector.TargetConversation,
		strings.TrimSpace(snapshot.ConversationID),
		"",
		notificationprojector.Action(
			notificationprojector.ActionOpenChat,
			"Open Chat",
			notificationprojector.ActionStylePrimary,
			notificationprojector.CanonicalChatDeepLink(strings.TrimSpace(snapshot.ConversationID)),
			strings.TrimSpace(snapshot.ConversationID) != "",
		),
		notificationsrepo.NotificationActionRecord{},
		strings.TrimSpace(snapshot.ConversationID),
		firstNonEmpty(strings.TrimSpace(snapshot.GigID), strings.TrimSpace(card.GetGigId())),
		firstNonEmpty(strings.TrimSpace(card.GetQuoteId()), ""),
		"",
		false,
	)

	if _, _, err := r.feed.UpsertThreadFromEvent(ctx, "", thread, data, time.Now().UTC()); err != nil {
		return false, fmt.Errorf("reconcile smart chat thread viewer=%s projection=%s: %w", snapshot.ViewerID, snapshot.SmartProjectionKey, err)
	}
	return true, nil
}

func (r *ChatProjectionReconciler) lookupUserSummary(
	ctx context.Context,
	cache map[uuid.UUID]*userclient.UserSummary,
	userID uuid.UUID,
) *userclient.UserSummary {
	if userID == uuid.Nil || r.userClient == nil {
		return nil
	}
	if cached, ok := cache[userID]; ok {
		return cached
	}
	summary, err := r.userClient.GetUserSummary(ctx, userID)
	if err != nil {
		cache[userID] = nil
		return nil
	}
	cache[userID] = summary
	return summary
}

func smartCardPreview(card *gigv1.WorkflowCard) string {
	if card == nil {
		return "sent an update"
	}
	preview := firstNonEmpty(
		strings.TrimSpace(card.GetTitle()),
		strings.TrimSpace(card.GetBody()),
		strings.TrimSpace(card.GetStateLabel()),
	)
	if preview == "" {
		preview = "sent an update"
	}
	if len(preview) > 100 {
		preview = preview[:100] + "..."
	}
	return preview
}
