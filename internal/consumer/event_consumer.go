package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protojson"
)

type subjectSubscription struct {
	sub     *nats.Subscription
	subject string
	durable string
}

type notificationService interface {
	CreateNotification(
		ctx context.Context,
		userID uuid.UUID,
		notifType string,
		title, body string,
		data map[string]string,
		actorID, targetID uuid.UUID,
		targetType string,
		priority string,
	) error
	PatchNotificationData(
		ctx context.Context,
		userID uuid.UUID,
		notifType string,
		actorID *uuid.UUID,
		targetID *uuid.UUID,
		patch map[string]string,
	) error
	BulkPatchNotificationData(
		ctx context.Context,
		userID uuid.UUID,
		notifType string,
		targetID uuid.UUID,
		patch map[string]string,
	) error
}

type userLookupClient interface {
	GetFollowers(ctx context.Context, userID uuid.UUID, limit, offset int) ([]uuid.UUID, int64, error)
	GetUserSummary(ctx context.Context, userID uuid.UUID) (*userclient.UserSummary, error)
}

type threadFeedService interface {
	UpsertThreadFromEvent(
		ctx context.Context,
		eventID string,
		thread *notificationsrepo.NotificationThread,
		payload map[string]string,
		occurredAt time.Time,
	) (*notificationsrepo.NotificationThread, bool, error)
	DeleteThreadFromEvent(
		ctx context.Context,
		eventID string,
		userID uuid.UUID,
		aggregateKey string,
		kind string,
		payload map[string]string,
		occurredAt time.Time,
	) error
	GetThreadByAggregateKey(ctx context.Context, userID uuid.UUID, aggregateKey string) (*notificationsrepo.NotificationThread, error)
}

// EventConsumer consumes events from JetStream and creates notifications
type EventConsumer struct {
	nc           *nats.Conn
	js           nats.JetStreamContext
	subs         []subjectSubscription
	notifService notificationService
	feedService  threadFeedService
	userClient   userLookupClient
	cfg          *config.NATSConfig
}

// NewEventConsumer creates a new event consumer
func NewEventConsumer(
	cfg *config.NATSConfig,
	notifService notificationService,
	feedService threadFeedService,
	userClient userLookupClient,
) *EventConsumer {
	return &EventConsumer{
		cfg:          cfg,
		notifService: notifService,
		feedService:  feedService,
		userClient:   userClient,
	}
}

// Start starts consuming messages from all subjects
func (c *EventConsumer) Start(ctx context.Context) error {
	subjects := []string{
		c.cfg.Subjects.InteractionEvents,
		c.cfg.Subjects.UserEvents,
		c.cfg.Subjects.VideoEvents,
		c.cfg.Subjects.ChatEvents,
		c.cfg.Subjects.GigEvents,
	}

	if len(c.cfg.Servers) == 0 || strings.TrimSpace(strings.Join(c.cfg.Servers, ",")) == "" {
		return fmt.Errorf("NATS_SERVERS is required")
	}
	if strings.TrimSpace(c.cfg.AuthToken) == "" {
		return fmt.Errorf("NATS_AUTH_TOKEN is required")
	}
	nc, err := nats.Connect(strings.Join(c.cfg.Servers, ","), nats.Token(c.cfg.AuthToken), nats.Name("vihi-notification-service-consumer"))
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("create JetStream context: %w", err)
	}
	c.nc = nc
	c.js = js
	c.subs = make([]subjectSubscription, 0, len(subjects))

	for _, subject := range subjects {
		stream, err := streamForSubject(subject)
		if err != nil {
			log.Printf("Skipping subject=%s: %v", subject, err)
			continue
		}
		durable := deriveDurableName(c.cfg.Durable, subject)
		sub, err := js.PullSubscribe(
			subject,
			durable,
			nats.BindStream(stream),
			nats.ManualAck(),
			nats.AckExplicit(),
			nats.AckWait(30*time.Second),
			nats.MaxDeliver(5),
		)
		if err != nil {
			log.Printf("Subscribe failed subject=%s durable=%s: %v", subject, durable, err)
			continue
		}
		ss := subjectSubscription{sub: sub, subject: subject, durable: durable}
		c.subs = append(c.subs, ss)
		go c.consumeSubject(ctx, ss)
	}

	return nil
}

// Stop stops all consumers
func (c *EventConsumer) Stop() error {
	for _, sub := range c.subs {
		if sub.sub != nil {
			_ = sub.sub.Drain()
		}
	}
	if c.nc != nil {
		c.nc.Close()
	}
	return nil
}

func (c *EventConsumer) consumeSubject(ctx context.Context, ss subjectSubscription) {
	subject := ss.subject
	log.Printf("Starting consumer for subject: %s", subject)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Stopping consumer for subject: %s", subject)
			return
		default:
		}

		msgs, err := ss.sub.Fetch(1, nats.MaxWait(2*time.Second))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if err == nats.ErrTimeout {
				continue
			}
			log.Printf("Error fetching message from %s: %v", subject, err)
			time.Sleep(time.Second)
			continue
		}

		for _, msg := range msgs {
			if err := c.handleMessage(ctx, subject, msg.Data); err != nil {
				log.Printf("Error handling message from %s: %v", subject, err)
				continue
			}
			if err := msg.Ack(); err != nil {
				log.Printf("Error acking message from %s: %v", subject, err)
			}
		}
	}
}

func (c *EventConsumer) handleMessage(ctx context.Context, subject string, payload []byte) error {
	switch subject {
	case c.cfg.Subjects.InteractionEvents:
		return c.handleInteractionCloudEvent(ctx, payload)
	case c.cfg.Subjects.UserEvents:
		return c.handleFollowEvent(ctx, payload)
	case c.cfg.Subjects.VideoEvents:
		return c.handleVideoProcessedEvent(ctx, payload)
	case c.cfg.Subjects.ChatEvents:
		return c.handleChatMessageEvent(ctx, payload)
	case c.cfg.Subjects.GigEvents:
		return c.handleGigEvent(ctx, payload)
	default:
		log.Printf("Unknown subject: %s", subject)
		return nil
	}
}

func (c *EventConsumer) applyNotificationThread(
	ctx context.Context,
	eventID string,
	thread *notificationsrepo.NotificationThread,
	payload map[string]string,
	occurredAt time.Time,
) error {
	if c.feedService == nil || thread == nil {
		return nil
	}
	_, _, err := c.feedService.UpsertThreadFromEvent(ctx, strings.TrimSpace(eventID), thread, payload, occurredAt)
	return err
}

func (c *EventConsumer) applyExistingNotificationThread(
	ctx context.Context,
	eventID string,
	thread *notificationsrepo.NotificationThread,
	payload map[string]string,
	occurredAt time.Time,
) error {
	if c.feedService == nil || thread == nil {
		return nil
	}
	existing, err := c.feedService.GetThreadByAggregateKey(ctx, thread.UserID, thread.AggregateKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if existing == nil {
		return nil
	}
	thread.ID = existing.ID
	return c.applyNotificationThread(ctx, eventID, thread, payload, occurredAt)
}

func (c *EventConsumer) deleteNotificationThread(
	ctx context.Context,
	eventID string,
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	payload map[string]string,
	occurredAt time.Time,
) error {
	if c.feedService == nil || userID == uuid.Nil || strings.TrimSpace(aggregateKey) == "" {
		return nil
	}
	return c.feedService.DeleteThreadFromEvent(ctx, strings.TrimSpace(eventID), userID, aggregateKey, kind, payload, occurredAt)
}

func (c *EventConsumer) upsertExistingFollowThread(
	ctx context.Context,
	eventID string,
	viewerID uuid.UUID,
	actorID uuid.UUID,
	title string,
	body string,
	metadata map[string]string,
	primary notificationsrepo.NotificationActionRecord,
	occurredAt time.Time,
) error {
	if c.feedService == nil || viewerID == uuid.Nil || actorID == uuid.Nil {
		return nil
	}
	aggregateKey := notificationprojector.FollowAggregateKey(viewerID.String(), actorID.String())
	thread, err := c.feedService.GetThreadByAggregateKey(ctx, viewerID, aggregateKey)
	if err != nil || thread == nil {
		return err
	}
	mergedMetadata := map[string]string{}
	if len(thread.Metadata) > 0 {
		_ = json.Unmarshal(thread.Metadata, &mergedMetadata)
	}
	for key, value := range metadata {
		mergedMetadata[key] = value
	}
	updated := *thread
	if strings.TrimSpace(title) != "" {
		updated.Title = title
	}
	if strings.TrimSpace(body) != "" {
		updated.Body = body
	}
	updated.State = notificationprojector.StateInfo
	updated.Metadata, _ = json.Marshal(mergedMetadata)
	updated.PrimaryActionType = nullableString(primary.Type)
	updated.PrimaryActionLabel = nullableString(primary.Label)
	updated.PrimaryActionStyle = nullableString(primary.Style)
	updated.PrimaryActionDeepLink = nullableString(primary.DeepLink)
	updated.PrimaryActionEnabled = primary.Enabled
	return c.applyNotificationThread(ctx, strings.TrimSpace(eventID), &updated, mergedMetadata, occurredAt)
}

func buildNotificationThread(
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	state string,
	title string,
	body string,
	metadata map[string]string,
	actorID uuid.UUID,
	actorDisplayName string,
	actorUsername string,
	actorAvatarURL string,
	targetType string,
	targetID string,
	targetParentID string,
	primaryAction notificationsrepo.NotificationActionRecord,
	secondaryAction notificationsrepo.NotificationActionRecord,
	conversationID string,
	gigID string,
	quoteID string,
	videoID string,
	isRead bool,
) *notificationsrepo.NotificationThread {
	if metadata == nil {
		metadata = map[string]string{}
	}
	metadataJSON, _ := json.Marshal(metadata)
	thread := &notificationsrepo.NotificationThread{
		UserID:                  userID,
		AggregateKey:            aggregateKey,
		Kind:                    kind,
		State:                   state,
		Title:                   title,
		Body:                    body,
		Metadata:                metadataJSON,
		TargetType:              targetType,
		TargetID:                strings.TrimSpace(targetID),
		TargetParentID:          nullableString(strings.TrimSpace(targetParentID)),
		PrimaryActionType:       nullableString(primaryAction.Type),
		PrimaryActionLabel:      nullableString(primaryAction.Label),
		PrimaryActionStyle:      nullableString(primaryAction.Style),
		PrimaryActionDeepLink:   nullableString(primaryAction.DeepLink),
		PrimaryActionEnabled:    primaryAction.Enabled,
		SecondaryActionType:     nullableString(secondaryAction.Type),
		SecondaryActionLabel:    nullableString(secondaryAction.Label),
		SecondaryActionStyle:    nullableString(secondaryAction.Style),
		SecondaryActionDeepLink: nullableString(secondaryAction.DeepLink),
		SecondaryActionEnabled:  secondaryAction.Enabled,
		ConversationID:          parseNullableUUID(conversationID),
		GigID:                   parseNullableUUID(gigID),
		QuoteID:                 parseNullableUUID(quoteID),
		VideoID:                 parseNullableUUID(videoID),
		IsRead:                  isRead,
	}
	if actorID != uuid.Nil {
		thread.ActorID = models.NullUUID{UUID: actorID, Valid: true}
	}
	if strings.TrimSpace(actorUsername) != "" {
		thread.ActorUsername = nullableString(actorUsername)
	}
	if strings.TrimSpace(actorDisplayName) != "" {
		thread.ActorDisplayName = nullableString(actorDisplayName)
	}
	if strings.TrimSpace(actorAvatarURL) != "" {
		thread.ActorAvatarURL = nullableString(actorAvatarURL)
	}
	return thread
}

func nullableString(value string) models.NullString {
	value = strings.TrimSpace(value)
	if value == "" {
		return models.NullString{}
	}
	return models.NullString{NullString: sql.NullString{String: value, Valid: true}}
}

func parseNullableUUID(raw string) models.NullUUID {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return models.NullUUID{}
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return models.NullUUID{}
	}
	return models.NullUUID{UUID: parsed, Valid: true}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}

func cloneStringMap(source map[string]string) map[string]string {
	cloned := make(map[string]string, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func sanitizeNotificationState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case notificationprojector.StatePending,
		notificationprojector.StateAccepted,
		notificationprojector.StateRejected,
		"denied",
		notificationprojector.StateWithdrawn,
		notificationprojector.StateCancelled,
		notificationprojector.StateCompleted,
		notificationprojector.StateExpired,
		notificationprojector.StateInfo:
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return ""
	}
}

// CloudEventEnvelope matches interaction-service CloudEvents v1.0 structure
type cloudEventEnvelope struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        string          `json:"time"`
	Data        json.RawMessage `json:"data"`
}

// Interaction CloudEvent types (match interaction-service publisher; unknown types ignored)
const (
	interactionEventTypeLikeCreated    = "interaction.like.created"
	interactionEventTypeCommentCreated = "interaction.comment.created"
	interactionEventTypeShareCreated   = "interaction.share.created"
	interactionEventTypeMentionCreated = "interaction.mention.created"
	interactionEventTypeReplyCreated   = "interaction.reply.created"
)

// Interaction event payloads (match interaction-service publisher; OwnerID optional for notification target)
type interactionLikeData struct {
	EventID      string `json:"event_id"`
	EventType    string `json:"event_type"`
	UserID       string `json:"user_id"`
	ContentID    string `json:"content_id"`
	IsLiked      bool   `json:"is_liked"`
	LikeCount    int64  `json:"like_count"`
	OwnerID      string `json:"owner_id,omitempty"` // optional; when set, notify this user
	DisplayName  string `json:"display_name,omitempty"`
	Username     string `json:"username,omitempty"`
	AvatarURL    string `json:"avatar_url,omitempty"`
	ThumbnailURL string `json:"thumbnail_url,omitempty"`
}
type interactionCommentData struct {
	EventID          string   `json:"event_id"`
	EventType        string   `json:"event_type"`
	UserID           string   `json:"user_id"`
	ContentID        string   `json:"content_id"`
	CommentID        string   `json:"comment_id"`
	ParentID         string   `json:"parent_id,omitempty"`
	ParentUserID     string   `json:"parent_user_id,omitempty"`
	Content          string   `json:"content,omitempty"`
	CommentCount     int64    `json:"comment_count"`
	OwnerID          string   `json:"owner_id,omitempty"`
	MentionedUserIDs []string `json:"mentioned_user_ids,omitempty"`
	DisplayName      string   `json:"display_name,omitempty"`
	Username         string   `json:"username,omitempty"`
	AvatarURL        string   `json:"avatar_url,omitempty"`
	ThumbnailURL     string   `json:"thumbnail_url,omitempty"`
}
type interactionShareData struct {
	EventID      string `json:"event_id"`
	EventType    string `json:"event_type"`
	UserID       string `json:"user_id"`
	ContentID    string `json:"content_id"`
	Platform     string `json:"platform"`
	ShareCount   int64  `json:"share_count"`
	OwnerID      string `json:"owner_id,omitempty"`
	DisplayName  string `json:"display_name,omitempty"`
	Username     string `json:"username,omitempty"`
	AvatarURL    string `json:"avatar_url,omitempty"`
	ThumbnailURL string `json:"thumbnail_url,omitempty"`
}

// handleInteractionCloudEvent routes interaction.events by CloudEvent type and parses ce.Data
func (c *EventConsumer) handleInteractionCloudEvent(ctx context.Context, payload []byte) error {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		return err
	}
	switch ce.Type {
	case interactionEventTypeLikeCreated:
		var data interactionLikeData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		return c.handleInteractionLike(ctx, data)
	case interactionEventTypeCommentCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		return c.handleInteractionComment(ctx, data)
	case interactionEventTypeMentionCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		return c.handleInteractionMention(ctx, data)
	case interactionEventTypeReplyCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		return c.handleInteractionReply(ctx, data)
	case interactionEventTypeShareCreated:
		var data interactionShareData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		return c.handleInteractionShare(ctx, data)
	default:
		return nil
	}
}

func (c *EventConsumer) handleInteractionLike(ctx context.Context, data interactionLikeData) error {
	if !data.IsLiked {
		return nil
	}
	ownerID := data.OwnerID
	if ownerID == "" {
		return nil
	}
	ownerUUID, err := uuid.Parse(ownerID)
	if err != nil {
		return err
	}
	userUUID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	contentUUID, err := uuid.Parse(data.ContentID)
	if err != nil {
		return err
	}
	if ownerUUID == userUUID {
		return nil
	}
	actorDisplayName := actorNameFromFields(data.DisplayName, data.Username)
	dataMap := map[string]string{
		"content_id":         data.ContentID,
		"type":               "like",
		"event_id":           data.EventID,
		"actor_display_name": actorDisplayName,
	}
	if data.Username != "" {
		dataMap["actor_username"] = data.Username
	}
	if data.AvatarURL != "" {
		dataMap["actor_avatar_url"] = data.AvatarURL
	}
	if data.ThumbnailURL != "" {
		dataMap["thumbnail_url"] = data.ThumbnailURL
	}
	dataMap["action_id"] = "OPEN_VIDEO"
	dataMap["action_deep_link"] = "vihi://video/" + data.ContentID
	body := withActorOrFallback(actorDisplayName, "%s liked your video", "Your video was liked")
	if err := c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeLike,
		"New like", body,
		dataMap, userUUID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return c.applyNotificationThread(
		ctx,
		data.EventID,
		buildNotificationThread(
			ownerUUID,
			notificationprojector.SocialAggregateKey(data.EventID),
			notificationprojector.KindSocialLike,
			notificationprojector.StateInfo,
			"New like",
			body,
			dataMap,
			userUUID,
			actorDisplayName,
			data.Username,
			data.AvatarURL,
			notificationprojector.TargetVideo,
			data.ContentID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenVideo, "Open Video", notificationprojector.ActionStylePrimary, "vihi://video/"+data.ContentID, true),
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			data.ContentID,
			false,
		),
		dataMap,
		time.Now().UTC(),
	)
}

func (c *EventConsumer) handleInteractionComment(ctx context.Context, data interactionCommentData) error {
	ownerID := data.OwnerID
	if ownerID == "" {
		return nil
	}
	ownerUUID, err := uuid.Parse(ownerID)
	if err != nil {
		return err
	}
	userUUID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	contentUUID, err := uuid.Parse(data.ContentID)
	if err != nil {
		return err
	}
	if ownerUUID == userUUID {
		return nil
	}
	body := data.Content
	if len(body) > 100 {
		body = body[:100] + "..."
	}
	actorName := actorNameFromFields(data.DisplayName, data.Username)
	dataMap := map[string]string{
		"content_id":         data.ContentID,
		"comment_id":         data.CommentID,
		"type":               "comment",
		"event_id":           data.EventID,
		"actor_display_name": actorName,
	}
	if data.Username != "" {
		dataMap["actor_username"] = data.Username
	}
	if data.AvatarURL != "" {
		dataMap["actor_avatar_url"] = data.AvatarURL
	}
	if data.ThumbnailURL != "" {
		dataMap["thumbnail_url"] = data.ThumbnailURL
	}
	dataMap["action_id"] = "OPEN_VIDEO"
	dataMap["action_deep_link"] = "vihi://video/" + data.ContentID
	if err := c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeComment,
		withActorOrFallback(actorName, "New comment from %s", "New comment"), body,
		dataMap, userUUID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return c.applyNotificationThread(
		ctx,
		data.EventID,
		buildNotificationThread(
			ownerUUID,
			notificationprojector.SocialAggregateKey(data.EventID),
			notificationprojector.KindSocialComment,
			notificationprojector.StateInfo,
			withActorOrFallback(actorName, "New comment from %s", "New comment"),
			body,
			dataMap,
			userUUID,
			actorName,
			data.Username,
			data.AvatarURL,
			notificationprojector.TargetComment,
			data.CommentID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenVideo, "Open Video", notificationprojector.ActionStylePrimary, "vihi://video/"+data.ContentID, true),
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			data.ContentID,
			false,
		),
		dataMap,
		time.Now().UTC(),
	)
}

func (c *EventConsumer) handleInteractionMention(ctx context.Context, data interactionCommentData) error {
	if len(data.MentionedUserIDs) == 0 {
		return nil
	}
	actorID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	contentUUID, err := uuid.Parse(data.ContentID)
	if err != nil {
		return err
	}
	body := data.Content
	if len(body) > 100 {
		body = body[:100] + "..."
	}
	for _, mentionedUserID := range data.MentionedUserIDs {
		mentionedUUID, parseErr := uuid.Parse(mentionedUserID)
		if parseErr != nil || mentionedUUID == actorID {
			continue
		}
		payload := map[string]string{
			"content_id":         data.ContentID,
			"comment_id":         data.CommentID,
			"type":               "mention",
			"event_id":           data.EventID,
			"actor_display_name": actorNameFromFields(data.DisplayName, data.Username),
			"action_id":          "OPEN_VIDEO",
			"action_deep_link":   "vihi://video/" + data.ContentID,
		}
		if data.Username != "" {
			payload["actor_username"] = data.Username
		}
		if data.AvatarURL != "" {
			payload["actor_avatar_url"] = data.AvatarURL
		}
		if data.ThumbnailURL != "" {
			payload["thumbnail_url"] = data.ThumbnailURL
		}
		if err := c.notifService.CreateNotification(
			ctx, mentionedUUID, models.NotificationTypeMention,
			"Mentioned in comment", body,
			payload, actorID, contentUUID, "video", models.PriorityNormal,
		); err != nil {
			log.Printf("[mention] failed creating mention notification target=%s: %v", mentionedUserID, err)
		}
		_ = c.applyNotificationThread(
			ctx,
			data.EventID+":"+mentionedUserID,
			buildNotificationThread(
				mentionedUUID,
				notificationprojector.SocialAggregateKey(data.EventID+":"+mentionedUserID),
				notificationprojector.KindSocialMention,
				notificationprojector.StateInfo,
				"Mentioned in comment",
				body,
				payload,
				actorID,
				actorNameFromFields(data.DisplayName, data.Username),
				data.Username,
				data.AvatarURL,
				notificationprojector.TargetComment,
				data.CommentID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenVideo, "Open Video", notificationprojector.ActionStylePrimary, "vihi://video/"+data.ContentID, true),
				notificationsrepo.NotificationActionRecord{},
				"",
				"",
				"",
				data.ContentID,
				false,
			),
			payload,
			time.Now().UTC(),
		)
	}
	return nil
}

func (c *EventConsumer) handleInteractionReply(ctx context.Context, data interactionCommentData) error {
	if data.ParentUserID == "" {
		return nil
	}
	parentUUID, err := uuid.Parse(data.ParentUserID)
	if err != nil {
		return err
	}
	actorID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	if parentUUID == actorID {
		return nil
	}
	contentUUID, err := uuid.Parse(data.ContentID)
	if err != nil {
		return err
	}
	body := data.Content
	if len(body) > 100 {
		body = body[:100] + "..."
	}
	payload := map[string]string{
		"content_id":         data.ContentID,
		"comment_id":         data.CommentID,
		"parent_comment_id":  data.ParentID,
		"type":               "reply",
		"event_id":           data.EventID,
		"actor_display_name": actorNameFromFields(data.DisplayName, data.Username),
		"action_id":          "OPEN_VIDEO",
		"action_deep_link":   "vihi://video/" + data.ContentID,
	}
	if data.Username != "" {
		payload["actor_username"] = data.Username
	}
	if data.AvatarURL != "" {
		payload["actor_avatar_url"] = data.AvatarURL
	}
	if data.ThumbnailURL != "" {
		payload["thumbnail_url"] = data.ThumbnailURL
	}
	actorName := actorNameFromFields(data.DisplayName, data.Username)
	if err := c.notifService.CreateNotification(
		ctx, parentUUID, models.NotificationTypeReply,
		withActorOrFallback(actorName, "New reply from %s", "New reply"),
		body,
		payload, actorID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return c.applyNotificationThread(
		ctx,
		data.EventID,
		buildNotificationThread(
			parentUUID,
			notificationprojector.SocialAggregateKey(data.EventID),
			notificationprojector.KindSocialReply,
			notificationprojector.StateInfo,
			withActorOrFallback(actorName, "New reply from %s", "New reply"),
			body,
			payload,
			actorID,
			actorName,
			data.Username,
			data.AvatarURL,
			notificationprojector.TargetComment,
			data.CommentID,
			data.ParentID,
			notificationprojector.Action(notificationprojector.ActionOpenVideo, "Open Video", notificationprojector.ActionStylePrimary, "vihi://video/"+data.ContentID, true),
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			data.ContentID,
			false,
		),
		payload,
		time.Now().UTC(),
	)
}

func (c *EventConsumer) handleInteractionShare(ctx context.Context, data interactionShareData) error {
	ownerID := data.OwnerID
	if ownerID == "" {
		return nil
	}
	ownerUUID, err := uuid.Parse(ownerID)
	if err != nil {
		return err
	}
	userUUID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	contentUUID, err := uuid.Parse(data.ContentID)
	if err != nil {
		return err
	}
	if ownerUUID == userUUID {
		return nil
	}
	actorName := actorNameFromFields(data.DisplayName, data.Username)
	dataMap := map[string]string{
		"content_id":         data.ContentID,
		"platform":           data.Platform,
		"type":               "share",
		"event_id":           data.EventID,
		"actor_display_name": actorName,
	}
	if data.Username != "" {
		dataMap["actor_username"] = data.Username
	}
	if data.AvatarURL != "" {
		dataMap["actor_avatar_url"] = data.AvatarURL
	}
	if data.ThumbnailURL != "" {
		dataMap["thumbnail_url"] = data.ThumbnailURL
	}
	if err := c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeTrending,
		"Video shared", withActorOrFallback(actorName, "%s shared your video", "Your video was shared"),
		dataMap, userUUID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return c.applyNotificationThread(
		ctx,
		data.EventID,
		buildNotificationThread(
			ownerUUID,
			notificationprojector.SocialAggregateKey(data.EventID),
			notificationprojector.KindSocialTrending,
			notificationprojector.StateInfo,
			"Video shared",
			withActorOrFallback(actorName, "%s shared your video", "Your video was shared"),
			dataMap,
			userUUID,
			actorName,
			data.Username,
			data.AvatarURL,
			notificationprojector.TargetVideo,
			data.ContentID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenVideo, "Open Video", notificationprojector.ActionStylePrimary, "vihi://video/"+data.ContentID, true),
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			data.ContentID,
			false,
		),
		dataMap,
		time.Now().UTC(),
	)
}

// User event types (CloudEvents type field; unknown types are ignored for future compatibility)
const userEventTypeFollowCreated = "vihi.user.follow.created"
const userEventTypeUnfollowCreated = "vihi.user.unfollow.created"

// userFollowEventData is the CloudEvent data payload for follow events
type userFollowEventData struct {
	FollowerID          string `json:"follower_id"`
	FollowingID         string `json:"following_id"`
	EventID             string `json:"event_id,omitempty"`
	AggregateKey        string `json:"aggregate_key,omitempty"`
	FollowerDisplayName string `json:"follower_display_name,omitempty"`
	FollowerUsername    string `json:"follower_username,omitempty"`
	FollowerAvatarURL   string `json:"follower_avatar_url,omitempty"`
	ViewerFollowsActor  *bool  `json:"viewer_follows_actor,omitempty"`
	Timestamp           int64  `json:"timestamp"`
	FollowerCount       int64  `json:"follower_count,omitempty"`
}

func (c *EventConsumer) handleFollowEvent(ctx context.Context, payload []byte) error {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		return err
	}
	if ce.Type != userEventTypeFollowCreated && ce.Type != userEventTypeUnfollowCreated {
		return nil
	}
	var data userFollowEventData
	if err := json.Unmarshal(ce.Data, &data); err != nil {
		return err
	}
	followingID, err := uuid.Parse(data.FollowingID)
	if err != nil {
		return err
	}
	followerID, err := uuid.Parse(data.FollowerID)
	if err != nil {
		return err
	}
	occurredAt := time.Now().UTC()
	if ce.Time != "" {
		if parsed, parseErr := time.Parse(time.RFC3339, ce.Time); parseErr == nil {
			occurredAt = parsed.UTC()
		}
	}
	aggregateKey := strings.TrimSpace(data.AggregateKey)
	if aggregateKey == "" {
		aggregateKey = notificationprojector.FollowAggregateKey(data.FollowingID, data.FollowerID)
	}
	viewerFollowsActor := data.ViewerFollowsActor != nil && *data.ViewerFollowsActor
	eventPayload := map[string]string{
		"follower_id":          data.FollowerID,
		"following_id":         data.FollowingID,
		"viewer_follows_actor": strconv.FormatBool(viewerFollowsActor),
	}
	if data.EventID != "" {
		eventPayload["event_id"] = data.EventID
	}

	if ce.Type == userEventTypeUnfollowCreated {
		_ = c.notifService.PatchNotificationData(ctx, followerID, models.NotificationTypeFollow, &followingID, nil, map[string]string{
			"i_follow_actor": "false",
		})
		_ = c.deleteNotificationThread(ctx, firstNonEmpty(data.EventID, ce.ID), followingID, aggregateKey, notificationprojector.KindFollowReceived, eventPayload, occurredAt)
		_ = c.upsertExistingFollowThread(
			ctx,
			firstNonEmpty(data.EventID, ce.ID)+":"+followerID.String(),
			followerID,
			followingID,
			"Follower update",
			"Follow back to reconnect.",
			map[string]string{
				"follower_id": data.FollowingID,
			},
			notificationprojector.Action(notificationprojector.ActionFollowBack, "Follow Back", notificationprojector.ActionStylePrimary, "", true),
			occurredAt,
		)
		return nil
	}

	// For FollowCreated: Update existing reciprocal notification if any
	_ = c.notifService.PatchNotificationData(ctx, followerID, models.NotificationTypeFollow, &followingID, nil, map[string]string{
		"i_follow_actor": "true",
	})

	actorName := actorNameFromFields(data.FollowerDisplayName, data.FollowerUsername)
	dataMap := map[string]string{
		"follower_id":        data.FollowerID,
		"type":               "follow",
		"event_id":           ce.ID,
		"actor_display_name": actorName,
		"actor_username":     data.FollowerUsername,
		"actor_avatar_url":   data.FollowerAvatarURL,
		"action_id":          "OPEN_PROFILE",
		"action_deep_link":   "vihi://profile/" + data.FollowerID,
	}
	if err := c.notifService.CreateNotification(
		ctx, followingID, models.NotificationTypeFollow,
		"New follower", withActorOrFallback(actorName, "%s started following you", "You have a new follower"),
		dataMap, followerID, followingID, "user", models.PriorityHigh,
	); err != nil {
		return err
	}
	primaryAction := notificationprojector.Action(notificationprojector.ActionFollowBack, "Follow Back", notificationprojector.ActionStylePrimary, "", true)
	if viewerFollowsActor {
		primaryAction = notificationprojector.Action(notificationprojector.ActionOpenChat, "Message", notificationprojector.ActionStylePrimary, "", true)
	}
	if err := c.applyNotificationThread(
		ctx,
		firstNonEmpty(data.EventID, ce.ID),
		buildNotificationThread(
			followingID,
			aggregateKey,
			notificationprojector.KindFollowReceived,
			notificationprojector.StateInfo,
			"New follower",
			withActorOrFallback(actorName, "%s started following you", "You have a new follower"),
			map[string]string{
				"event_id":             firstNonEmpty(data.EventID, ce.ID),
				"viewer_follows_actor": strconv.FormatBool(viewerFollowsActor),
			},
			followerID,
			actorName,
			data.FollowerUsername,
			data.FollowerAvatarURL,
			notificationprojector.TargetUser,
			data.FollowerID,
			"",
			primaryAction,
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			"",
			false,
		),
		eventPayload,
		occurredAt,
	); err != nil {
		return err
	}
	if viewerFollowsActor {
		_ = c.upsertExistingFollowThread(
			ctx,
			firstNonEmpty(data.EventID, ce.ID)+":"+followerID.String(),
			followerID,
			followingID,
			"Follow update",
			"You can message this creator now.",
			map[string]string{
				"viewer_follows_actor": "true",
			},
			notificationprojector.Action(notificationprojector.ActionOpenChat, "Message", notificationprojector.ActionStylePrimary, "", true),
			occurredAt,
		)
	}
	if isFollowerMilestone(data.FollowerCount) {
		milestonePayload := map[string]string{
			"type":             "milestone",
			"event_id":         ce.ID + ":milestone",
			"milestone_kind":   "followers",
			"milestone_value":  strconv.FormatInt(data.FollowerCount, 10),
			"action_id":        "OPEN_PROFILE",
			"action_deep_link": "vihi://profile/" + data.FollowingID,
		}
		return c.notifService.CreateNotification(
			ctx, followingID, models.NotificationTypeMilestone,
			"Milestone reached!", "Your profile reached a new follower milestone.",
			milestonePayload, followerID, followingID, "user", models.PriorityHigh,
		)
	}
	return nil
}

// videoProcessedData matches vihi-video-worker VideoProcessingCompletedEvent (from CloudEvent data)
type videoProcessedData struct {
	VideoID string `json:"video_id"`
	GigID   string `json:"gig_id"`
	UserID  string `json:"user_id"`
}

func (c *EventConsumer) handleVideoProcessedEvent(ctx context.Context, payload []byte) error {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		return err
	}
	if ce.Type != "vihi.video.processing.completed" {
		return nil
	}
	var data videoProcessedData
	if err := json.Unmarshal(ce.Data, &data); err != nil {
		return err
	}
	userID, err := uuid.Parse(data.UserID)
	if err != nil {
		return err
	}
	videoID, err := uuid.Parse(data.VideoID)
	if err != nil {
		return err
	}
	dataMap := map[string]string{"video_id": data.VideoID, "type": "video_ready", "event_id": ce.ID}
	if err := c.notifService.CreateNotification(
		ctx, userID, models.NotificationTypeVideoReady,
		"Video ready", "Your video is ready to watch",
		dataMap, uuid.Nil, videoID, "video", models.PriorityHigh,
	); err != nil {
		return err
	}
	return c.applyNotificationThread(
		ctx,
		ce.ID,
		buildNotificationThread(
			userID,
			notificationprojector.VideoWorkflowAggregateKey(data.UserID, data.VideoID, "ready"),
			notificationprojector.KindVideoWorkflow,
			notificationprojector.StateCompleted,
			"Video ready",
			"Your video is ready to watch",
			dataMap,
			uuid.Nil,
			"",
			"",
			"",
			notificationprojector.TargetVideo,
			data.VideoID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenVideo, "Watch", notificationprojector.ActionStylePrimary, "vihi://video/"+data.VideoID, true),
			notificationsrepo.NotificationActionRecord{},
			"",
			"",
			"",
			data.VideoID,
			false,
		),
		dataMap,
		time.Now().UTC(),
	)
}

// Chat event types (CloudEvents type field; unknown types ignored for future compatibility)
const chatEventTypeMessageSent = "vihi.chat.message.sent"

// chatMessageEventData is the CloudEvent data payload for message-sent
type chatMessageEventData struct {
	MessageID            string `json:"message_id"`
	EventID              string `json:"event_id,omitempty"`
	AggregateKey         string `json:"aggregate_key,omitempty"`
	ConversationID       string `json:"conversation_id"`
	WorkflowInstanceID   string `json:"workflow_instance_id,omitempty"`
	SmartProjectionKey   string `json:"smart_projection_key,omitempty"`
	SmartVersion         int64  `json:"smart_version,omitempty"`
	SenderID             string `json:"sender_id"`
	SenderDisplayName    string `json:"sender_display_name"`
	SenderUsername       string `json:"sender_username"`
	SenderAvatarURL      string `json:"sender_avatar_url"`
	RecipientID          string `json:"recipient_id"`
	Content              string `json:"content"`
	MessagePreview       string `json:"message_preview"`
	ThumbnailURL         string `json:"thumbnail_url"`
	MessageType          string `json:"message_type"`
	SmartCard            string `json:"smart_card"`
	NotificationEligible bool   `json:"notification_eligible,omitempty"`
	NotificationKind     string `json:"notification_kind,omitempty"`
	GigID                string `json:"gig_id"`
	Timestamp            int64  `json:"timestamp"`
}

func (c *EventConsumer) handleChatMessageEvent(ctx context.Context, payload []byte) error {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		log.Printf("[chat] failed to unmarshal CloudEvent: %v", err)
		return err
	}
	if ce.Type != chatEventTypeMessageSent {
		log.Printf("[chat] ignoring event type %q (expected %s)", ce.Type, chatEventTypeMessageSent)
		return nil
	}
	var event chatMessageEventData
	if err := json.Unmarshal(ce.Data, &event); err != nil {
		log.Printf("[chat] failed to unmarshal event data (id=%s): %v", ce.ID, err)
		return err
	}
	recipientID, err := uuid.Parse(event.RecipientID)
	if err != nil {
		log.Printf("[chat] invalid recipient_id %q (event id=%s): %v", event.RecipientID, ce.ID, err)
		return err
	}
	senderID, err := uuid.Parse(event.SenderID)
	if err != nil {
		log.Printf("[chat] invalid sender_id %q (event id=%s): %v", event.SenderID, ce.ID, err)
		return err
	}
	log.Printf("[chat] processing message_sent event_id=%s", ce.ID)
	data := map[string]string{
		"message_id":      event.MessageID,
		"conversation_id": event.ConversationID,
		"type":            "chat",
		"userId":          event.SenderID,
		"sender_id":       event.SenderID,
		"event_id":        ce.ID,
	}
	actorName := actorNameFromFields(event.SenderDisplayName, event.SenderUsername)
	data["actor_display_name"] = actorName
	if event.SenderUsername != "" {
		data["actor_username"] = event.SenderUsername
	}
	if event.SenderAvatarURL != "" {
		data["actor_avatar_url"] = event.SenderAvatarURL
	}
	if event.ThumbnailURL != "" {
		data["thumbnail_url"] = event.ThumbnailURL
	}
	if event.WorkflowInstanceID != "" {
		data["workflow_instance_id"] = event.WorkflowInstanceID
	}
	if event.SmartProjectionKey != "" {
		data["smart_projection_key"] = event.SmartProjectionKey
	}
	if event.SmartVersion > 0 {
		data["smart_version"] = strconv.FormatInt(event.SmartVersion, 10)
	}
	notifType := models.NotificationTypeMessage
	title := withActorOrFallback(actorName, "New message from %s", "New message")
	if strings.EqualFold(event.MessageType, "MESSAGE_TYPE_SMART") || strings.EqualFold(event.MessageType, "smart") {
		notifType = models.NotificationTypeSmartMessage
		title = withActorOrFallback(actorName, "New update from %s", "New update")
		data["type"] = "smart_message"
		if event.GigID != "" {
			data["gig_id"] = event.GigID
		}
		applyWorkflowCardNotificationData(data, event.SmartCard)
	}
	if isWorkflowChatNotification(data, event) {
		log.Printf("[chat] skipping workflow notification projection for event_id=%s conversation_id=%s", ce.ID, event.ConversationID)
		return nil
	}
	body := strings.TrimSpace(event.MessagePreview)
	if body == "" {
		body = strings.TrimSpace(event.Content)
	}
	if len(body) > 100 {
		body = body[:100] + "..."
	}
	data["message_preview"] = body
	if notifType == models.NotificationTypeSmartMessage {
		data["action_id"] = "OPEN_CHAT"
		data["action_deep_link"] = notificationprojector.CanonicalChatDeepLink(event.ConversationID)
	}
	err = c.notifService.CreateNotification(
		ctx, recipientID, notifType,
		title, body,
		data, senderID, uuid.Nil, "message", models.PriorityHigh,
	)
	if err != nil {
		log.Printf("[chat] CreateNotification failed event_id=%s: %v", ce.ID, err)
		return err
	}
	if notifType == models.NotificationTypeSmartMessage && event.NotificationEligible {
		state := notificationprojector.StateInfo
		if normalizedState := sanitizeNotificationState(data["interaction_state"]); normalizedState != "" {
			state = normalizedState
		} else if normalizedState := workflowNotificationState(data["workflow_state"]); normalizedState != "" {
			state = normalizedState
		}
		aggregateKey := strings.TrimSpace(event.AggregateKey)
		if aggregateKey == "" {
			aggregateKey = notificationprojector.SmartGigAggregateKey(
				event.RecipientID,
				firstNonEmpty(event.SmartProjectionKey, event.WorkflowInstanceID, event.MessageID),
			)
		}
		kind := notificationprojector.KindSmartGig
		if strings.TrimSpace(event.NotificationKind) == notificationprojector.KindGigRating {
			kind = notificationprojector.KindGigRating
		}
		if err := c.applyNotificationThread(
			ctx,
			firstNonEmpty(event.EventID, ce.ID),
			buildNotificationThread(
				recipientID,
				aggregateKey,
				kind,
				state,
				title,
				body,
				data,
				senderID,
				actorName,
				event.SenderUsername,
				event.SenderAvatarURL,
				notificationprojector.TargetConversation,
				event.ConversationID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenChat, "Open Chat", notificationprojector.ActionStylePrimary, notificationprojector.CanonicalChatDeepLink(event.ConversationID), true),
				notificationsrepo.NotificationActionRecord{},
				event.ConversationID,
				event.GigID,
				"",
				"",
				false,
			),
			data,
			time.Now().UTC(),
		); err != nil {
			return err
		}
	}
	log.Printf("[chat] notification created for event_id=%s", ce.ID)
	return nil
}

func isWorkflowChatNotification(data map[string]string, event chatMessageEventData) bool {
	if !strings.EqualFold(event.MessageType, "MESSAGE_TYPE_SMART") && !strings.EqualFold(event.MessageType, "smart") {
		return false
	}
	if strings.TrimSpace(event.WorkflowInstanceID) != "" {
		return true
	}
	if strings.TrimSpace(event.SmartProjectionKey) != "" {
		return true
	}
	if strings.TrimSpace(data["workflow_instance_id"]) != "" {
		return true
	}
	if strings.TrimSpace(data["workflow_state"]) != "" {
		return true
	}
	return strings.TrimSpace(event.SmartCard) != ""
}

func flattenStringMap(raw interface{}) map[string]string {
	out := map[string]string{}
	switch value := raw.(type) {
	case map[string]interface{}:
		for k, v := range value {
			text := strings.TrimSpace(fmt.Sprint(v))
			if text != "" {
				out[k] = text
			}
		}
	case map[string]string:
		for k, v := range value {
			text := strings.TrimSpace(v)
			if text != "" {
				out[k] = text
			}
		}
	}
	return out
}

func workflowNotificationState(raw string) string {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	normalized = strings.TrimPrefix(normalized, "gig_workflow_state_")
	switch normalized {
	case "awaiting_hire", "awaiting_worker_start", "awaiting_start_approval", "in_progress", "completion_requested", "happy_code_issued":
		return notificationprojector.StatePending
	case "completed":
		return notificationprojector.StateCompleted
	case "cancelled_by_poster", "cancelled_by_worker":
		return notificationprojector.StateCancelled
	case "superseded":
		return notificationprojector.StateRejected
	case "cancellation_requested_by_poster", "cancellation_requested_by_worker":
		return notificationprojector.StateInfo
	default:
		return ""
	}
}

func applyWorkflowCardNotificationData(data map[string]string, raw string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return
	}
	card := &gigv1.WorkflowCard{}
	if err := protojson.Unmarshal([]byte(raw), card); err != nil {
		return
	}
	if workflowID := strings.TrimSpace(card.GetWorkflowInstanceId()); workflowID != "" {
		data["workflow_instance_id"] = workflowID
	}
	if projectionKey := strings.TrimSpace(card.GetProjectionKey()); projectionKey != "" {
		data["smart_projection_key"] = projectionKey
	}
	if version := card.GetVersion(); version > 0 {
		data["smart_version"] = strconv.FormatInt(version, 10)
	}
	if workflowState := strings.TrimSpace(card.GetWorkflowState().String()); workflowState != "" {
		data["workflow_state"] = workflowState
		if mapped := workflowNotificationState(workflowState); mapped != "" {
			data["interaction_state"] = mapped
		}
	}
	if encoded := encodeClientActions(workflowCardClientActions(card)); encoded != "" {
		data["client_actions"] = encoded
	}
}

func workflowCardClientActions(card *gigv1.WorkflowCard) []map[string]string {
	if card == nil || len(card.GetActions()) == 0 {
		return nil
	}
	out := make([]map[string]string, 0, len(card.GetActions()))
	for _, action := range card.GetActions() {
		if action == nil {
			continue
		}
		item := map[string]string{
			"label": strings.TrimSpace(action.GetLabel()),
		}
		if value := strings.ToLower(strings.TrimPrefix(action.GetActionType().String(), "GIG_WORKFLOW_ACTION_TYPE_")); value != "" && value != "unspecified" {
			item["action_type"] = value
		}
		if value := strings.ToLower(strings.TrimPrefix(action.GetStyle().String(), "WORKFLOW_ACTION_STYLE_")); value != "" && value != "unspecified" {
			item["style"] = value
		}
		if action.GetRequiresConfirmation() {
			item["requires_confirmation"] = "true"
		}
		if value := strings.TrimSpace(action.GetConfirmationTitle()); value != "" {
			item["confirmation_title"] = value
		}
		if value := strings.TrimSpace(action.GetConfirmationBody()); value != "" {
			item["confirmation_body"] = value
		}
		out = append(out, item)
	}
	return out
}

func encodeClientActions(raw interface{}) string {
	payload, err := json.Marshal(raw)
	if err != nil {
		return ""
	}
	return string(payload)
}

func setInteractionMetadata(data map[string]string, state string, actions ...map[string]string) {
	state = strings.TrimSpace(state)
	if state == "" {
		delete(data, "interaction_state")
	} else {
		data["interaction_state"] = state
	}
	if len(actions) == 0 {
		delete(data, "client_actions")
		return
	}
	if encoded := encodeClientActions(actions); encoded != "" {
		data["client_actions"] = encoded
		return
	}
	delete(data, "client_actions")
}

// Gig event types (published by gig-service to vihi.gig.events.v1)
const (
	gigEventCreated        = "gig.created"
	gigEventQuotePlaced    = "gig.quote.placed"
	gigEventQuoteAccepted  = "gig.quote.accepted"
	gigEventQuoteRejected  = "gig.quote.rejected"
	gigEventHired          = "gig.hired"
	gigEventCompleted      = "gig.completed"
	gigEventCancelled      = "gig.cancelled"
	gigEventQuotaRefunded  = "gig.quota_refunded"
	gigEventQuoteWithdrawn = "gig.quote.withdrawn"
)

func suppressGigConversationNotification(payload gigEventPayload) bool {
	if strings.TrimSpace(payload.ConversationID) == "" {
		return false
	}
	switch payload.Event {
	case gigEventQuoteAccepted, gigEventHired, gigEventCompleted, gigEventCancelled:
		return true
	default:
		return false
	}
}

// gigEventPayload is the JSON payload for gig events (gig-service producer)
type gigEventPayload struct {
	Event              string   `json:"event"`
	EventID            string   `json:"event_id,omitempty"`
	AggregateKey       string   `json:"aggregate_key,omitempty"`
	WorkflowInstanceID string   `json:"workflow_instance_id,omitempty"`
	GigID              string   `json:"gig_id"`
	QuoteID            string   `json:"quote_id"`
	ConversationID     string   `json:"conversation_id"`
	ActorUsername      string   `json:"actor_username"`
	ActorAvatarURL     string   `json:"actor_avatar_url"`
	ThumbnailURL       string   `json:"thumbnail_url"`
	PosterID           string   `json:"poster_id"`
	QuoterID           string   `json:"quoter_id"`
	HiredUserID        string   `json:"hired_user_id"`
	WorkerID           string   `json:"worker_id"`
	GigTitle           string   `json:"gig_title"`
	Amount             int64    `json:"amount"`
	QuotaRefunded      bool     `json:"quota_refunded"`
	RejectedQuoterIDs  []string `json:"rejected_quoter_ids"`
	CancelledBy        string   `json:"cancelled_by"`
}

func (c *EventConsumer) handleGigEvent(ctx context.Context, raw []byte) error {
	var payload gigEventPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		log.Printf("[gig] failed to unmarshal gig event: %v", err)
		return err
	}
	gigUUID, _ := uuid.Parse(payload.GigID)
	eventID := strings.TrimSpace(payload.EventID)
	if eventID == "" {
		eventID = strings.TrimSpace(fmt.Sprintf("%s:%s:%s:%s", payload.Event, payload.GigID, payload.QuoteID, payload.ConversationID))
	}
	data := map[string]string{"gig_id": payload.GigID, "type": "gig", "event_id": eventID}
	if payload.QuoteID != "" {
		data["quote_id"] = payload.QuoteID
	}
	if payload.WorkflowInstanceID != "" {
		data["workflow_instance_id"] = payload.WorkflowInstanceID
	}
	if payload.GigTitle != "" {
		data["gig_title"] = payload.GigTitle
	}
	if payload.ActorUsername != "" {
		data["actor_username"] = payload.ActorUsername
	}
	if payload.ActorUsername != "" {
		data["actor_display_name"] = actorNameFromFields(payload.ActorUsername, payload.ActorUsername)
	}
	if payload.ActorAvatarURL != "" {
		data["actor_avatar_url"] = payload.ActorAvatarURL
	}
	if payload.ThumbnailURL != "" {
		data["thumbnail_url"] = payload.ThumbnailURL
	}
	chatDeepLink := notificationprojector.CanonicalChatDeepLink(payload.ConversationID)

	switch payload.Event {
	case gigEventCreated:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil {
			return nil
		}
		data["action_id"] = "OPEN_GIG"
		data["action_deep_link"] = "vihi://gig/" + payload.GigID
		return c.fanOutNewGigPostingPush(ctx, posterID, gigUUID, payload, data)

	case gigEventQuotePlaced:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil || payload.QuoterID == "" {
			return nil
		}
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		actorName := actorNameFromFields(payload.ActorUsername, payload.ActorUsername)
		if payload.Amount > 0 {
			data["amount"] = strconv.FormatInt(payload.Amount, 10)
		}
		data["action_id"] = "OPEN_GIG"
		data["action_deep_link"] = "vihi://gig/" + payload.GigID
		setInteractionMetadata(
			data,
			"pending",
			map[string]string{"key": "ACCEPT_QUOTE", "label": "Accept", "style": "primary"},
			map[string]string{"key": "DENY_QUOTE", "label": "Deny", "style": "destructive"},
		)
		if err := c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeNewQuote,
			"New quote", withActorOrFallback(actorName, "%s placed a quote on your gig", "A quote was placed on your gig"),
			data, quoterID, gigUUID, "gig", models.PriorityHigh); err != nil {
			return err
		}
		return c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				posterID,
				notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
				notificationprojector.KindGigQuoteReceived,
				notificationprojector.StatePending,
				"New quote",
				withActorOrFallback(actorName, "%s placed a quote on your gig", "A quote was placed on your gig"),
				data,
				quoterID,
				actorName,
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationprojector.Action(notificationprojector.ActionAcceptQuote, "Accept", notificationprojector.ActionStylePrimary, "", true),
				notificationprojector.Action(notificationprojector.ActionRejectQuote, "Reject", notificationprojector.ActionStyleDestructive, "", true),
				"",
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)

	case gigEventQuoteAccepted:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil || payload.PosterID == "" {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		setInteractionMetadata(
			data,
			"accepted",
			map[string]string{"key": "OPEN_CHAT", "label": "Chat", "style": "primary"},
		)
		if payload.ConversationID != "" {
			data["conversation_id"] = payload.ConversationID
			data["action_id"] = "OPEN_CHAT"
			data["action_deep_link"] = chatDeepLink
		} else {
			data["action_id"] = "OPEN_GIG"
			data["action_deep_link"] = "vihi://gig/" + payload.GigID
		}
		posterThread := buildNotificationThread(
			posterID,
			notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
			notificationprojector.KindGigQuoteReceived,
			notificationprojector.StateAccepted,
			"Quote accepted",
			"Accepted quote is ready for chat.",
			data,
			quoterID,
			actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, chatDeepLink, payload.ConversationID != ""),
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)

		// Update the poster's original NEW_QUOTE notification to reflect the accepted state.
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, &quoterID, &gigUUID, map[string]string{
			"interaction_state": "accepted",
			"client_actions": encodeClientActions([]map[string]string{
				{"key": "OPEN_CHAT", "label": "Chat", "style": "primary"},
			}),
		})
		if suppressGigConversationNotification(payload) {
			return c.applyExistingNotificationThread(ctx, eventID, posterThread, data, time.Now().UTC())
		}

		if err := c.notifService.CreateNotification(ctx, quoterID, models.NotificationTypeQuoteAccepted,
			"Quote accepted", "Your quote was accepted",
			data, posterID, gigUUID, "gig", models.PriorityHigh); err != nil {
			return err
		}
		if err := c.applyNotificationThread(
			ctx,
			eventID,
			posterThread,
			data,
			time.Now().UTC(),
		); err != nil {
			return err
		}
		return c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				quoterID,
				notificationprojector.QuoteOutcomeAggregateKey(payload.QuoterID, payload.QuoteID),
				notificationprojector.KindGigQuoteOutcome,
				notificationprojector.StateAccepted,
				"Quote accepted",
				"Your quote was accepted.",
				data,
				posterID,
				actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, chatDeepLink, payload.ConversationID != ""),
				notificationsrepo.NotificationActionRecord{},
				payload.ConversationID,
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)

	case gigEventQuoteRejected:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		notifType := models.NotificationTypeQuoteRejected
		title, body := "Quote declined", "Your quote was not selected"
		if payload.QuotaRefunded {
			notifType = models.NotificationTypeQuotaRefunded
			title, body = "Quote declined", "Your quote was not selected. Your daily quote quota has been refunded."
		}
		setInteractionMetadata(data, "denied")

		// Update the poster's original NEW_QUOTE notification to reflect the denied state
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, &quoterID, &gigUUID, map[string]string{
			"interaction_state": "denied",
			"client_actions":    "",
		})

		data["action_id"] = "OPEN_GIG"
		data["action_deep_link"] = "vihi://gig/" + payload.GigID
		if err := c.notifService.CreateNotification(ctx, quoterID, notifType, title, body,
			data, posterID, gigUUID, "gig", models.PriorityNormal); err != nil {
			return err
		}
		if err := c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				posterID,
				notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
				notificationprojector.KindGigQuoteReceived,
				notificationprojector.StateRejected,
				"Quote rejected",
				"Rejected quote no longer needs action.",
				data,
				quoterID,
				actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationsrepo.NotificationActionRecord{},
				notificationsrepo.NotificationActionRecord{},
				"",
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		); err != nil {
			return err
		}
		return c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				quoterID,
				notificationprojector.QuoteOutcomeAggregateKey(payload.QuoterID, payload.QuoteID),
				notificationprojector.KindGigQuoteOutcome,
				notificationprojector.StateRejected,
				title,
				body,
				data,
				posterID,
				actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStyleSecondary, "vihi://gig/"+payload.GigID, true),
				notificationsrepo.NotificationActionRecord{},
				"",
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)

	case gigEventQuoteWithdrawn:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil {
			return nil
		}
		quoterID, _ := uuid.Parse(payload.QuoterID)

		// Update the poster's original NEW_QUOTE notification to reflect the withdrawn state
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, &quoterID, &gigUUID, map[string]string{
			"interaction_state": "withdrawn",
			"client_actions":    "",
		})
		return c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				posterID,
				notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
				notificationprojector.KindGigQuoteReceived,
				notificationprojector.StateWithdrawn,
				"Quote withdrawn",
				"The quoter withdrew this quote.",
				data,
				quoterID,
				actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationsrepo.NotificationActionRecord{},
				notificationsrepo.NotificationActionRecord{},
				"",
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)

	case gigEventHired:
		hiredID, err := uuid.Parse(payload.HiredUserID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		posterThread := buildNotificationThread(
			posterID,
			notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
			notificationprojector.KindGigQuoteReceived,
			notificationprojector.StateHired,
			"Worker hired",
			"You hired this quoter.",
			data,
			hiredID,
			actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, chatDeepLink, payload.ConversationID != ""),
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)
		hiredThread := buildNotificationThread(
			hiredID,
			notificationprojector.QuoteOutcomeAggregateKey(payload.HiredUserID, payload.QuoteID),
			notificationprojector.KindGigQuoteOutcome,
			notificationprojector.StateHired,
			"You're hired!",
			"You were selected for this gig.",
			data,
			posterID,
			actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenChat, "Chat", notificationprojector.ActionStylePrimary, chatDeepLink, payload.ConversationID != ""),
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)

		// Update the poster's original NEW_QUOTE notification for the hired person
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, &hiredID, &gigUUID, map[string]string{
			"interaction_state": "completed",
			"client_actions": encodeClientActions([]map[string]string{
				{"key": "OPEN_CHAT", "label": "Chat", "style": "primary"},
			}),
		})
		if suppressGigConversationNotification(payload) {
			if err := c.applyExistingNotificationThread(ctx, eventID, posterThread, data, time.Now().UTC()); err != nil {
				return err
			}
			return c.applyExistingNotificationThread(ctx, eventID, hiredThread, data, time.Now().UTC())
		}
		if err := c.notifService.CreateNotification(ctx, hiredID, models.NotificationTypeHired,
			"You're hired!", "You were selected for the gig",
			data, posterID, gigUUID, "gig", models.PriorityHigh); err != nil {
			return err
		}
		_ = c.applyNotificationThread(
			ctx,
			eventID,
			posterThread,
			data,
			time.Now().UTC(),
		)
		_ = c.applyNotificationThread(
			ctx,
			eventID,
			hiredThread,
			data,
			time.Now().UTC(),
		)

		for _, quoterIDStr := range payload.RejectedQuoterIDs {
			rejID, err := uuid.Parse(quoterIDStr)
			if err != nil {
				continue
			}

			// Update the poster's original NEW_QUOTE notifications for the rejected quoters
			_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, &rejID, &gigUUID, map[string]string{
				"interaction_state": "denied",
				"client_actions":    "",
			})
			_ = c.notifService.CreateNotification(ctx, rejID, models.NotificationTypeQuotaRefunded,
				"Gig filled", "Another quoter was selected. Your quote quota has been refunded.",
				data, posterID, gigUUID, "gig", models.PriorityNormal)
			_ = c.applyNotificationThread(
				ctx,
				eventID+":"+rejID.String(),
				buildNotificationThread(
					rejID,
					notificationprojector.GigLifecycleAggregateKey(rejID.String(), payload.GigID, "quota_refunded"),
					notificationprojector.KindGigQuotaRefunded,
					notificationprojector.StateRejected,
					"Gig filled",
					"Another quoter was selected. Your quote quota was refunded.",
					data,
					posterID,
					actorNameFromFields(payload.ActorUsername, payload.ActorUsername),
					payload.ActorUsername,
					payload.ActorAvatarURL,
					notificationprojector.TargetGig,
					payload.GigID,
					"",
					notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStyleSecondary, "vihi://gig/"+payload.GigID, true),
					notificationsrepo.NotificationActionRecord{},
					"",
					payload.GigID,
					"",
					"",
					false,
				),
				data,
				time.Now().UTC(),
			)
		}
		return nil

	case gigEventCompleted:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil {
			return nil
		}
		workerID, _ := uuid.Parse(payload.WorkerID)
		posterCompletedThread := buildNotificationThread(
			posterID,
			notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
			notificationprojector.KindGigQuoteReceived,
			notificationprojector.StateCompleted,
			"Gig completed",
			"The gig has been marked complete.",
			data,
			workerID,
			"",
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)
		workerCompletedThread := buildNotificationThread(
			workerID,
			notificationprojector.QuoteOutcomeAggregateKey(payload.WorkerID, payload.QuoteID),
			notificationprojector.KindGigQuoteOutcome,
			notificationprojector.StateCompleted,
			"Gig completed",
			"The gig has been marked complete.",
			data,
			posterID,
			"",
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)
		if suppressGigConversationNotification(payload) {
			if err := c.applyExistingNotificationThread(ctx, eventID+":poster", posterCompletedThread, data, time.Now().UTC()); err != nil {
				return err
			}
			return c.applyExistingNotificationThread(ctx, eventID+":worker", workerCompletedThread, data, time.Now().UTC())
		}
		if err := c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeGigCompleted,
			"Gig completed", "The gig has been marked complete",
			data, workerID, gigUUID, "gig", models.PriorityNormal); err != nil {
			return err
		}
		if payload.WorkerID != "" {
			_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeGigCompleted,
				"Gig completed", "The gig has been marked complete",
				data, posterID, gigUUID, "gig", models.PriorityNormal)
		}
		_ = c.applyNotificationThread(
			ctx,
			eventID+":poster",
			buildNotificationThread(
				posterID,
				notificationprojector.GigLifecycleAggregateKey(payload.PosterID, payload.GigID, "completed"),
				notificationprojector.KindGigCompleted,
				notificationprojector.StateCompleted,
				"Gig completed",
				"The gig has been marked complete.",
				data,
				workerID,
				"",
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
				notificationsrepo.NotificationActionRecord{},
				payload.ConversationID,
				payload.GigID,
				"",
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)
		if workerID != uuid.Nil {
			_ = c.applyNotificationThread(
				ctx,
				eventID+":worker",
				buildNotificationThread(
					workerID,
					notificationprojector.GigLifecycleAggregateKey(payload.WorkerID, payload.GigID, "completed"),
					notificationprojector.KindGigCompleted,
					notificationprojector.StateCompleted,
					"Gig completed",
					"The gig has been marked complete.",
					data,
					posterID,
					"",
					payload.ActorUsername,
					payload.ActorAvatarURL,
					notificationprojector.TargetGig,
					payload.GigID,
					"",
					notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
					notificationsrepo.NotificationActionRecord{},
					payload.ConversationID,
					payload.GigID,
					"",
					"",
					false,
				),
				data,
				time.Now().UTC(),
			)
		}
		return nil

	case gigEventCancelled:
		posterID, _ := uuid.Parse(payload.PosterID)
		workerID, _ := uuid.Parse(payload.WorkerID)
		title, body := "Gig cancelled", "The gig was cancelled."
		posterCancelledThread := buildNotificationThread(
			posterID,
			notificationprojector.QuoteReceivedAggregateKey(payload.PosterID, payload.QuoteID),
			notificationprojector.KindGigQuoteReceived,
			notificationprojector.StateCancelled,
			title,
			body,
			data,
			workerID,
			"",
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationsrepo.NotificationActionRecord{},
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)
		workerCancelledThread := buildNotificationThread(
			workerID,
			notificationprojector.QuoteOutcomeAggregateKey(payload.WorkerID, payload.QuoteID),
			notificationprojector.KindGigQuoteOutcome,
			notificationprojector.StateCancelled,
			title,
			body,
			data,
			posterID,
			"",
			payload.ActorUsername,
			payload.ActorAvatarURL,
			notificationprojector.TargetGig,
			payload.GigID,
			"",
			notificationsrepo.NotificationActionRecord{},
			notificationsrepo.NotificationActionRecord{},
			payload.ConversationID,
			payload.GigID,
			payload.QuoteID,
			"",
			false,
		)

		if posterID != uuid.Nil {
			_ = c.notifService.BulkPatchNotificationData(ctx, posterID, models.NotificationTypeNewQuote, gigUUID, map[string]string{
				"interaction_state": "cancelled",
				"client_actions":    "",
			})
		}
		if suppressGigConversationNotification(payload) {
			if err := c.applyExistingNotificationThread(ctx, eventID+":poster", posterCancelledThread, data, time.Now().UTC()); err != nil {
				return err
			}
			return c.applyExistingNotificationThread(ctx, eventID+":worker", workerCancelledThread, data, time.Now().UTC())
		}

		if payload.CancelledBy == "poster" && payload.WorkerID != "" {
			_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeGigCancelled, title, body, data, posterID, gigUUID, "gig", models.PriorityNormal)
			_ = c.applyNotificationThread(
				ctx,
				eventID+":worker",
				buildNotificationThread(
					workerID,
					notificationprojector.GigLifecycleAggregateKey(payload.WorkerID, payload.GigID, "cancelled"),
					notificationprojector.KindGigCancelled,
					notificationprojector.StateCancelled,
					title,
					body,
					data,
					posterID,
					"",
					payload.ActorUsername,
					payload.ActorAvatarURL,
					notificationprojector.TargetGig,
					payload.GigID,
					"",
					notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
					notificationsrepo.NotificationActionRecord{},
					payload.ConversationID,
					payload.GigID,
					"",
					"",
					false,
				),
				data,
				time.Now().UTC(),
			)
		} else if payload.CancelledBy == "worker" && payload.PosterID != "" {
			_ = c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeGigCancelled, title, body, data, workerID, gigUUID, "gig", models.PriorityNormal)
			_ = c.applyNotificationThread(
				ctx,
				eventID+":poster",
				buildNotificationThread(
					posterID,
					notificationprojector.GigLifecycleAggregateKey(payload.PosterID, payload.GigID, "cancelled"),
					notificationprojector.KindGigCancelled,
					notificationprojector.StateCancelled,
					title,
					body,
					data,
					workerID,
					"",
					payload.ActorUsername,
					payload.ActorAvatarURL,
					notificationprojector.TargetGig,
					payload.GigID,
					"",
					notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStylePrimary, "vihi://gig/"+payload.GigID, true),
					notificationsrepo.NotificationActionRecord{},
					payload.ConversationID,
					payload.GigID,
					"",
					"",
					false,
				),
				data,
				time.Now().UTC(),
			)
		} else {
			// CancelGig (before hire) or generic: notify both if present
			if payload.PosterID != "" {
				_ = c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeGigCancelled, title, body, data, uuid.Nil, gigUUID, "gig", models.PriorityNormal)
			}
			if payload.WorkerID != "" {
				_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeGigCancelled, title, body, data, uuid.Nil, gigUUID, "gig", models.PriorityNormal)
			}
		}
		return nil

	case gigEventQuotaRefunded:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		if err := c.notifService.CreateNotification(ctx, quoterID, models.NotificationTypeQuotaRefunded,
			"Quote quota refunded", "Your quote quota has been refunded.",
			data, posterID, gigUUID, "gig", models.PriorityNormal); err != nil {
			return err
		}
		return c.applyNotificationThread(
			ctx,
			eventID,
			buildNotificationThread(
				quoterID,
				notificationprojector.GigLifecycleAggregateKey(payload.QuoterID, payload.GigID, "quota_refunded"),
				notificationprojector.KindGigQuotaRefunded,
				notificationprojector.StateInfo,
				"Quote quota refunded",
				"Your quote quota has been refunded.",
				data,
				posterID,
				"",
				payload.ActorUsername,
				payload.ActorAvatarURL,
				notificationprojector.TargetGig,
				payload.GigID,
				"",
				notificationprojector.Action(notificationprojector.ActionOpenGig, "View Gig", notificationprojector.ActionStyleSecondary, "vihi://gig/"+payload.GigID, true),
				notificationsrepo.NotificationActionRecord{},
				"",
				payload.GigID,
				payload.QuoteID,
				"",
				false,
			),
			data,
			time.Now().UTC(),
		)

	default:
		log.Printf("[gig] unknown gig event type: %s", payload.Event)
		return nil
	}
}

func (c *EventConsumer) fanOutNewGigPostingPush(
	ctx context.Context,
	posterID uuid.UUID,
	gigID uuid.UUID,
	payload gigEventPayload,
	data map[string]string,
) error {
	if c.userClient == nil {
		log.Printf("[gig] skipping follower fan-out for gig.created gig=%s: user client not configured", payload.GigID)
		return nil
	}

	actorName := actorNameFromFields(payload.ActorUsername, payload.ActorUsername)
	if summary, err := c.userClient.GetUserSummary(ctx, posterID); err == nil && summary != nil {
		if actorName == "" {
			actorName = strings.TrimSpace(summary.DisplayName)
		}
		if strings.TrimSpace(summary.Username) != "" {
			data["actor_username"] = summary.Username
		}
		if strings.TrimSpace(summary.AvatarURL) != "" {
			data["actor_avatar_url"] = summary.AvatarURL
		}
	} else if err != nil {
		log.Printf("[gig] failed to resolve poster summary poster=%s gig=%s: %v", posterID, payload.GigID, err)
	}
	if actorName != "" {
		data["actor_display_name"] = actorName
	}

	title := "New gig posting"
	body := "Someone you follow posted a new gig"
	if actorName != "" && strings.TrimSpace(payload.GigTitle) != "" {
		body = fmt.Sprintf("%s posted a new gig: %s", actorName, payload.GigTitle)
	} else if actorName != "" {
		body = fmt.Sprintf("%s posted a new gig", actorName)
	} else if strings.TrimSpace(payload.GigTitle) != "" {
		body = fmt.Sprintf("Someone you follow posted a new gig: %s", payload.GigTitle)
	}

	const pageSize = 500
	for offset := 0; ; offset += pageSize {
		followerIDs, total, err := c.userClient.GetFollowers(ctx, posterID, pageSize, offset)
		if err != nil {
			return err
		}
		if len(followerIDs) == 0 {
			return nil
		}

		for _, followerID := range followerIDs {
			if followerID == uuid.Nil || followerID == posterID {
				continue
			}
			if err := c.notifService.CreateNotification(
				ctx,
				followerID,
				models.NotificationTypeNewGigPosting,
				title,
				body,
				cloneStringMap(data),
				posterID,
				gigID,
				"gig",
				models.PriorityNormal,
			); err != nil {
				return err
			}
		}

		if total > 0 && int64(offset+len(followerIDs)) >= total {
			return nil
		}
		if len(followerIDs) < pageSize {
			return nil
		}
	}
}

func deriveDurableName(base, subject string) string {
	switch subject {
	case "vihi.user.events.v1":
		return base + "-user"
	case "vihi.chat.events.v1":
		return base + "-chat"
	case "vihi.gig.events.v1":
		return base + "-gig"
	default:
		return base
	}
}

func streamForSubject(subject string) (string, error) {
	switch subject {
	case "vihi.interaction.engagement.events.v1":
		return "INTERACTION_EVENTS", nil
	case "vihi.video.lifecycle.events.v1", "vihi.video.processing.events.v1":
		return "VIDEO_EVENTS", nil
	case "vihi.user.events.v1", "vihi.chat.events.v1":
		return "USER_CHAT_EVENTS", nil
	case "vihi.gig.events.v1", "vihi.share.events.v1":
		return "GIG_SHARE_EVENTS", nil
	default:
		return "", fmt.Errorf("unknown stream for subject %q", subject)
	}
}

func actorNameFromFields(displayName, username string) string {
	if v := strings.TrimSpace(displayName); v != "" {
		return v
	}
	if v := strings.TrimSpace(username); v != "" {
		return v
	}
	return ""
}

func withActorOrFallback(actorName, withNameFmt, fallback string) string {
	if strings.TrimSpace(actorName) == "" {
		return fallback
	}
	return fmt.Sprintf(withNameFmt, actorName)
}

func isFollowerMilestone(count int64) bool {
	if count <= 0 {
		return false
	}
	switch count {
	case 10, 50, 100, 500, 1000, 5000, 10000:
		return true
	default:
		return false
	}
}
