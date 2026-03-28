package consumer

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

type GigQuoteProjectionFilter struct {
	QuoteID        uuid.UUID
	GigID          uuid.UUID
	ConversationID uuid.UUID
	From           time.Time
	To             time.Time
	Limit          int
}

type ProjectionReconcileResult struct {
	MatchedQuotes int
	Upserts       int
	Deletes       int
}

type gigProjectionSource interface {
	ListGigQuoteProjectionSnapshots(ctx context.Context, filter GigQuoteProjectionFilter) ([]*GigQuoteProjectionSnapshot, error)
}

type GigQuoteProjectionSnapshot struct {
	QuoteID                uuid.UUID      `db:"quote_id"`
	GigID                  uuid.UUID      `db:"gig_id"`
	PosterID               uuid.UUID      `db:"poster_id"`
	QuoterID               uuid.UUID      `db:"quoter_id"`
	GigTitle               string         `db:"gig_title"`
	QuoteAmount            int64          `db:"quote_amount"`
	QuoteCurrency          string         `db:"quote_currency"`
	QuoteStatus            string         `db:"quote_status"`
	QuoteConversationID    uuid.NullUUID  `db:"quote_conversation_id"`
	GigStatus              string         `db:"gig_status"`
	GigHiredQuoteID        uuid.NullUUID  `db:"gig_hired_quote_id"`
	GigHiredUserID         uuid.NullUUID  `db:"gig_hired_user_id"`
	OrderStatus            sql.NullString `db:"order_status"`
	OrderWorkerID          uuid.NullUUID  `db:"order_worker_id"`
	OrderAcceptedPrice     sql.NullInt64  `db:"order_accepted_price"`
	OrderCurrency          sql.NullString `db:"order_currency"`
	WorkflowID             uuid.NullUUID  `db:"workflow_id"`
	WorkflowState          sql.NullString `db:"workflow_state"`
	WorkflowVersion        sql.NullInt64  `db:"workflow_version"`
	WorkflowConversationID uuid.NullUUID  `db:"workflow_conversation_id"`
	WorkflowWorkerID       uuid.NullUUID  `db:"workflow_worker_id"`
}

type GigProjectionSQLSource struct {
	db *sqlx.DB
}

func NewGigProjectionSQLSource(db *sqlx.DB) *GigProjectionSQLSource {
	return &GigProjectionSQLSource{db: db}
}

func (s *GigProjectionSQLSource) ListGigQuoteProjectionSnapshots(ctx context.Context, filter GigQuoteProjectionFilter) ([]*GigQuoteProjectionSnapshot, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("gig projection source is not configured")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 250
	}
	if limit > 5000 {
		limit = 5000
	}

	const listQuery = `
		SELECT DISTINCT q.id
		FROM quotes q
		JOIN gigs g ON g.id = q.gig_id
		WHERE ($1::uuid IS NULL OR q.id = $1::uuid)
		  AND ($2::uuid IS NULL OR q.gig_id = $2::uuid)
		  AND (
			$3::uuid IS NULL
			OR q.conversation_id = $3::uuid
			OR EXISTS (
				SELECT 1
				FROM gig_workflow_instances wf
				WHERE wf.quote_id = q.id
				  AND wf.conversation_id = $3::uuid
			)
		  )
		  AND (
			$4::timestamptz IS NULL
			OR q.updated_at >= $4::timestamptz
			OR g.updated_at >= $4::timestamptz
			OR EXISTS (
				SELECT 1
				FROM gig_orders go
				WHERE go.hired_quote_id = q.id
				  AND go.updated_at >= $4::timestamptz
			)
			OR EXISTS (
				SELECT 1
				FROM gig_workflow_instances wf
				WHERE wf.quote_id = q.id
				  AND wf.updated_at >= $4::timestamptz
			)
		  )
		  AND (
			$5::timestamptz IS NULL
			OR q.updated_at <= $5::timestamptz
			OR g.updated_at <= $5::timestamptz
			OR EXISTS (
				SELECT 1
				FROM gig_orders go
				WHERE go.hired_quote_id = q.id
				  AND go.updated_at <= $5::timestamptz
			)
			OR EXISTS (
				SELECT 1
				FROM gig_workflow_instances wf
				WHERE wf.quote_id = q.id
				  AND wf.updated_at <= $5::timestamptz
			)
		  )
		ORDER BY q.id
		LIMIT $6
	`

	var quoteIDs []uuid.UUID
	if err := s.db.SelectContext(
		ctx,
		&quoteIDs,
		listQuery,
		nullableUUIDArg(filter.QuoteID),
		nullableUUIDArg(filter.GigID),
		nullableUUIDArg(filter.ConversationID),
		nullableTimeArg(filter.From),
		nullableTimeArg(filter.To),
		limit,
	); err != nil {
		return nil, fmt.Errorf("list gig quote projection snapshots: %w", err)
	}

	snapshots := make([]*GigQuoteProjectionSnapshot, 0, len(quoteIDs))
	for _, quoteID := range quoteIDs {
		snapshot, err := s.loadGigQuoteProjectionSnapshot(ctx, quoteID)
		if err != nil {
			return nil, err
		}
		if snapshot != nil {
			snapshots = append(snapshots, snapshot)
		}
	}
	return snapshots, nil
}

func (s *GigProjectionSQLSource) loadGigQuoteProjectionSnapshot(ctx context.Context, quoteID uuid.UUID) (*GigQuoteProjectionSnapshot, error) {
	const query = `
		SELECT
			q.id AS quote_id,
			q.gig_id,
			g.poster_id,
			q.quoter_id,
			COALESCE(g.title, '') AS gig_title,
			q.amount AS quote_amount,
			q.currency AS quote_currency,
			q.status AS quote_status,
			q.conversation_id AS quote_conversation_id,
			g.status AS gig_status,
			g.hired_quote_id AS gig_hired_quote_id,
			g.hired_user_id AS gig_hired_user_id,
			go.status AS order_status,
			go.worker_id AS order_worker_id,
			go.accepted_price AS order_accepted_price,
			go.currency AS order_currency,
			wf.id AS workflow_id,
			wf.state AS workflow_state,
			wf.version AS workflow_version,
			wf.conversation_id AS workflow_conversation_id,
			wf.worker_id AS workflow_worker_id
		FROM quotes q
		JOIN gigs g ON g.id = q.gig_id
		LEFT JOIN gig_orders go ON go.hired_quote_id = q.id
		LEFT JOIN LATERAL (
			SELECT id, state, version, conversation_id, worker_id
			FROM gig_workflow_instances wf
			WHERE wf.quote_id = q.id
			ORDER BY wf.updated_at DESC, wf.created_at DESC
			LIMIT 1
		) wf ON TRUE
		WHERE q.id = $1
	`

	var snapshot GigQuoteProjectionSnapshot
	if err := s.db.GetContext(ctx, &snapshot, query, quoteID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("load gig quote projection snapshot %s: %w", quoteID, err)
	}
	return &snapshot, nil
}

type ProjectionReconciler struct {
	source     gigProjectionSource
	feed       threadFeedService
	userClient userLookupClient
}

func NewProjectionReconciler(source gigProjectionSource, feed threadFeedService, userClient userLookupClient) *ProjectionReconciler {
	return &ProjectionReconciler{
		source:     source,
		feed:       feed,
		userClient: userClient,
	}
}

func (r *ProjectionReconciler) ReconcileGigQuoteThreads(ctx context.Context, filter GigQuoteProjectionFilter) (*ProjectionReconcileResult, error) {
	if r == nil || r.source == nil {
		return nil, fmt.Errorf("projection reconciler source is not configured")
	}
	if r.feed == nil {
		return nil, fmt.Errorf("projection reconciler feed is not configured")
	}

	snapshots, err := r.source.ListGigQuoteProjectionSnapshots(ctx, filter)
	if err != nil {
		return nil, err
	}

	result := &ProjectionReconcileResult{MatchedQuotes: len(snapshots)}
	summaries := map[uuid.UUID]*userclient.UserSummary{}
	for _, snapshot := range snapshots {
		if snapshot == nil {
			continue
		}
		upserts, deletes, err := r.reconcileGigQuoteSnapshot(ctx, snapshot, summaries)
		if err != nil {
			return result, err
		}
		result.Upserts += upserts
		result.Deletes += deletes
	}
	return result, nil
}

func (r *ProjectionReconciler) reconcileGigQuoteSnapshot(
	ctx context.Context,
	snapshot *GigQuoteProjectionSnapshot,
	summaries map[uuid.UUID]*userclient.UserSummary,
) (int, int, error) {
	state := snapshot.projectionState()
	conversationID := snapshot.conversationID()
	posterSummary := r.lookupUserSummary(ctx, summaries, snapshot.PosterID)
	quoterSummary := r.lookupUserSummary(ctx, summaries, snapshot.QuoterID)

	posterData := snapshot.metadataForState(state, conversationID, quoterSummary)
	posterThread := snapshot.posterThread(state, conversationID, quoterSummary, posterData)
	if _, _, err := r.feed.UpsertThreadFromEvent(ctx, "", posterThread, posterData, time.Now().UTC()); err != nil {
		return 0, 0, fmt.Errorf("reconcile poster thread for quote %s: %w", snapshot.QuoteID, err)
	}

	upserts := 1
	deletes := 0

	if outcomeThread, outcomeData, shouldExist := snapshot.quoterOutcomeThread(state, conversationID, posterSummary); shouldExist {
		if _, _, err := r.feed.UpsertThreadFromEvent(ctx, "", outcomeThread, outcomeData, time.Now().UTC()); err != nil {
			return upserts, deletes, fmt.Errorf("reconcile quoter outcome thread for quote %s: %w", snapshot.QuoteID, err)
		}
		upserts++
	} else {
		if err := r.feed.DeleteThreadFromEvent(
			ctx,
			"",
			snapshot.QuoterID,
			notificationprojector.QuoteOutcomeAggregateKey(snapshot.QuoterID.String(), snapshot.QuoteID.String()),
			notificationprojector.KindGigQuoteOutcome,
			map[string]string{
				"gig_id":   snapshot.GigID.String(),
				"quote_id": snapshot.QuoteID.String(),
				"type":     "gig",
			},
			time.Now().UTC(),
		); err != nil {
			return upserts, deletes, fmt.Errorf("delete stale quoter outcome thread for quote %s: %w", snapshot.QuoteID, err)
		}
		deletes++
	}

	return upserts, deletes, nil
}

func (r *ProjectionReconciler) lookupUserSummary(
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

func (s *GigQuoteProjectionSnapshot) posterThread(
	state string,
	conversationID string,
	quoterSummary *userclient.UserSummary,
	metadata map[string]string,
) *notificationsrepo.NotificationThread {
	actorID := s.QuoterID
	actorName, actorUsername, actorAvatarURL := summaryFields(quoterSummary)

	title := "New quote"
	body := withActorOrFallback(actorName, "%s placed a quote on your gig", "A quote was placed on your gig")
	primary := notificationprojector.Action(notificationprojector.ActionAcceptQuote, "Accept", notificationprojector.ActionStylePrimary, "", true)
	secondary := notificationprojector.Action(notificationprojector.ActionRejectQuote, "Reject", notificationprojector.ActionStyleDestructive, "", true)

	switch state {
	case notificationprojector.StateAccepted:
		title = "Quote accepted"
		body = "Accepted quote is ready for chat."
		if conversationID != "" {
			primary = notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, notificationprojector.CanonicalChatDeepLink(conversationID), true)
		} else {
			primary = notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+s.GigID.String(), true)
		}
		secondary = notificationsrepo.NotificationActionRecord{}
	case notificationprojector.StateRejected:
		title = "Quote rejected"
		body = "Rejected quote no longer needs action."
		primary = notificationsrepo.NotificationActionRecord{}
		secondary = notificationsrepo.NotificationActionRecord{}
	case notificationprojector.StateWithdrawn:
		title = "Quote withdrawn"
		body = "The quoter withdrew this quote."
		primary = notificationsrepo.NotificationActionRecord{}
		secondary = notificationsrepo.NotificationActionRecord{}
	case notificationprojector.StateHired:
		title = "Worker hired"
		body = "You hired this quoter."
		primary = notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, notificationprojector.CanonicalChatDeepLink(conversationID), conversationID != "")
		secondary = notificationsrepo.NotificationActionRecord{}
	case notificationprojector.StateCompleted:
		title = "Gig completed"
		body = "The gig has been marked complete."
		primary = notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+s.GigID.String(), true)
		secondary = notificationsrepo.NotificationActionRecord{}
	case notificationprojector.StateCancelled:
		title = "Gig cancelled"
		body = "The gig was cancelled."
		primary = notificationsrepo.NotificationActionRecord{}
		secondary = notificationsrepo.NotificationActionRecord{}
	}

	return buildNotificationThread(
		s.PosterID,
		notificationprojector.QuoteReceivedAggregateKey(s.PosterID.String(), s.QuoteID.String()),
		notificationprojector.KindGigQuoteReceived,
		state,
		title,
		body,
		metadata,
		actorID,
		actorName,
		actorUsername,
		actorAvatarURL,
		notificationprojector.TargetGig,
		s.GigID.String(),
		"",
		primary,
		secondary,
		conversationID,
		s.GigID.String(),
		s.QuoteID.String(),
		"",
		false,
	)
}

func (s *GigQuoteProjectionSnapshot) quoterOutcomeThread(
	state string,
	conversationID string,
	posterSummary *userclient.UserSummary,
) (*notificationsrepo.NotificationThread, map[string]string, bool) {
	if s.QuoterID == uuid.Nil {
		return nil, nil, false
	}

	switch state {
	case notificationprojector.StatePending, notificationprojector.StateWithdrawn:
		return nil, nil, false
	}

	actorID := s.PosterID
	actorName, actorUsername, actorAvatarURL := summaryFields(posterSummary)
	metadata := s.metadataForState(state, conversationID, posterSummary)

	title := "Quote accepted"
	body := "Your quote was accepted."
	primary := notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, notificationprojector.CanonicalChatDeepLink(conversationID), conversationID != "")

	switch state {
	case notificationprojector.StateRejected:
		title = "Quote declined"
		body = "Your quote was not selected."
		primary = notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStyleSecondary, "vihi://gig/"+s.GigID.String(), true)
	case notificationprojector.StateAccepted:
		// defaults already match.
	case notificationprojector.StateHired:
		title = "You're hired!"
		body = "You were selected for this gig."
	case notificationprojector.StateCompleted:
		title = "Gig completed"
		body = "The gig has been marked complete."
		primary = notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+s.GigID.String(), true)
	case notificationprojector.StateCancelled:
		title = "Gig cancelled"
		body = "The gig was cancelled."
		primary = notificationsrepo.NotificationActionRecord{}
	}

	return buildNotificationThread(
		s.QuoterID,
		notificationprojector.QuoteOutcomeAggregateKey(s.QuoterID.String(), s.QuoteID.String()),
		notificationprojector.KindGigQuoteOutcome,
		state,
		title,
		body,
		metadata,
		actorID,
		actorName,
		actorUsername,
		actorAvatarURL,
		notificationprojector.TargetGig,
		s.GigID.String(),
		"",
		primary,
		notificationsrepo.NotificationActionRecord{},
		conversationID,
		s.GigID.String(),
		s.QuoteID.String(),
		"",
		false,
	), metadata, true
}

func (s *GigQuoteProjectionSnapshot) metadataForState(
	state string,
	conversationID string,
	actorSummary *userclient.UserSummary,
) map[string]string {
	data := map[string]string{
		"gig_id":   s.GigID.String(),
		"quote_id": s.QuoteID.String(),
		"type":     "gig",
	}
	if strings.TrimSpace(s.GigTitle) != "" {
		data["gig_title"] = s.GigTitle
	}
	if amount := s.displayAmount(); amount > 0 {
		data["amount"] = strconv.FormatInt(amount, 10)
	}
	if currency := s.displayCurrency(); currency != "" {
		data["currency"] = currency
	}
	if conversationID != "" {
		data["conversation_id"] = conversationID
	}
	if actorSummary != nil {
		if strings.TrimSpace(actorSummary.Username) != "" {
			data["actor_username"] = actorSummary.Username
			data["actor_display_name"] = actorNameFromFields(actorSummary.DisplayName, actorSummary.Username)
		}
		if strings.TrimSpace(actorSummary.AvatarURL) != "" {
			data["actor_avatar_url"] = actorSummary.AvatarURL
		}
	}
	if s.WorkflowID.Valid {
		data["workflow_instance_id"] = s.WorkflowID.UUID.String()
	}
	if s.WorkflowVersion.Valid && s.WorkflowVersion.Int64 > 0 {
		data["smart_version"] = strconv.FormatInt(s.WorkflowVersion.Int64, 10)
	}
	if workflowState := strings.TrimSpace(s.WorkflowState.String); workflowState != "" {
		data["workflow_state"] = workflowState
	}

	switch state {
	case notificationprojector.StatePending:
		data["action_id"] = notificationprojector.ActionOpenGig
		data["action_deep_link"] = "vihi://gig/" + s.GigID.String()
		setInteractionMetadata(
			data,
			notificationprojector.StatePending,
			map[string]string{"key": notificationprojector.ActionAcceptQuote, "label": "Accept", "style": notificationprojector.ActionStylePrimary},
			map[string]string{"key": notificationprojector.ActionRejectQuote, "label": "Reject", "style": notificationprojector.ActionStyleDestructive},
		)
	case notificationprojector.StateAccepted, notificationprojector.StateHired:
		if conversationID != "" {
			data["action_id"] = notificationprojector.ActionOpenChat
			data["action_deep_link"] = notificationprojector.CanonicalChatDeepLink(conversationID)
		} else {
			data["action_id"] = notificationprojector.ActionOpenGig
			data["action_deep_link"] = "vihi://gig/" + s.GigID.String()
		}
		setInteractionMetadata(
			data,
			state,
			map[string]string{"key": notificationprojector.ActionOpenChat, "label": "Chat", "style": notificationprojector.ActionStylePrimary},
		)
	case notificationprojector.StateRejected:
		data["action_id"] = notificationprojector.ActionOpenGig
		data["action_deep_link"] = "vihi://gig/" + s.GigID.String()
		setInteractionMetadata(data, "denied")
	case notificationprojector.StateWithdrawn:
		setInteractionMetadata(data, "withdrawn")
	case notificationprojector.StateCompleted:
		data["action_id"] = notificationprojector.ActionOpenGig
		data["action_deep_link"] = "vihi://gig/" + s.GigID.String()
		setInteractionMetadata(data, notificationprojector.StateCompleted)
	case notificationprojector.StateCancelled:
		setInteractionMetadata(data, notificationprojector.StateCancelled)
	}

	return data
}

func (s *GigQuoteProjectionSnapshot) conversationID() string {
	if s.WorkflowConversationID.Valid {
		return s.WorkflowConversationID.UUID.String()
	}
	if s.QuoteConversationID.Valid {
		return s.QuoteConversationID.UUID.String()
	}
	return ""
}

func (s *GigQuoteProjectionSnapshot) displayAmount() int64 {
	if s.OrderAcceptedPrice.Valid && s.OrderAcceptedPrice.Int64 > 0 {
		return s.OrderAcceptedPrice.Int64
	}
	if s.QuoteAmount > 0 {
		return s.QuoteAmount
	}
	return 0
}

func (s *GigQuoteProjectionSnapshot) displayCurrency() string {
	if strings.TrimSpace(s.OrderCurrency.String) != "" {
		return strings.TrimSpace(s.OrderCurrency.String)
	}
	return strings.TrimSpace(s.QuoteCurrency)
}

func (s *GigQuoteProjectionSnapshot) projectionState() string {
	switch strings.TrimSpace(s.WorkflowState.String) {
	case "completed":
		return notificationprojector.StateCompleted
	case "cancelled_by_poster", "cancelled_by_worker":
		return notificationprojector.StateCancelled
	case "awaiting_worker_start", "awaiting_start_approval", "in_progress", "completion_requested", "happy_code_issued":
		return notificationprojector.StateHired
	case "awaiting_hire":
		return notificationprojector.StateAccepted
	case "superseded":
		return notificationprojector.StateRejected
	}

	switch strings.TrimSpace(s.OrderStatus.String) {
	case "completed":
		return notificationprojector.StateCompleted
	case "cancelled_by_poster", "cancelled_by_worker":
		return notificationprojector.StateCancelled
	case "active":
		return notificationprojector.StateHired
	}

	switch strings.TrimSpace(s.GigStatus) {
	case "completed":
		return notificationprojector.StateCompleted
	case "cancelled":
		return notificationprojector.StateCancelled
	case "hired":
		if s.GigHiredQuoteID.Valid && s.GigHiredQuoteID.UUID == s.QuoteID {
			return notificationprojector.StateHired
		}
	}

	switch strings.TrimSpace(s.QuoteStatus) {
	case "rejected":
		return notificationprojector.StateRejected
	case "withdrawn":
		return notificationprojector.StateWithdrawn
	case "hired":
		return notificationprojector.StateHired
	case "accepted":
		return notificationprojector.StateAccepted
	}

	if s.GigHiredQuoteID.Valid && s.GigHiredQuoteID.UUID == s.QuoteID {
		return notificationprojector.StateHired
	}
	if s.conversationID() != "" {
		return notificationprojector.StateAccepted
	}
	return notificationprojector.StatePending
}

func summaryFields(summary *userclient.UserSummary) (displayName string, username string, avatarURL string) {
	if summary == nil {
		return "", "", ""
	}
	return actorNameFromFields(summary.DisplayName, summary.Username), strings.TrimSpace(summary.Username), strings.TrimSpace(summary.AvatarURL)
}

func nullableUUIDArg(value uuid.UUID) any {
	if value == uuid.Nil {
		return nil
	}
	return value
}

func nullableTimeArg(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}
