package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/feedclient"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/gigclient"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	xcurrency "golang.org/x/text/currency"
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
	ShouldSendNotification(ctx context.Context, userID uuid.UUID, notifType string) (bool, error)
}

type userLookupClient interface {
	GetFollowers(ctx context.Context, userID uuid.UUID, limit, offset int) ([]uuid.UUID, int64, error)
	GetUserSummary(ctx context.Context, userID uuid.UUID) (*userclient.UserSummary, error)
}

// EventConsumer consumes events from JetStream and creates notifications
type EventConsumer struct {
	nc           *nats.Conn
	js           nats.JetStreamContext
	subs         []subjectSubscription
	notifService notificationService
	userClient   userLookupClient
	feedClient   *feedclient.Client
	gigClient    *gigclient.Client
	redis        *redis.Client
	cfg          *config.NATSConfig
	features     config.FeatureFlags
	summaryMu    sync.Mutex
	summaryCache map[uuid.UUID]cachedUserSummary
}

const actorSummaryCacheTTL = 10 * time.Minute

type cachedUserSummary struct {
	summary   *userclient.UserSummary
	expiresAt time.Time
}

// NewEventConsumer creates a new event consumer
func NewEventConsumer(
	cfg *config.NATSConfig,
	notifService notificationService,
	userClient userLookupClient,
	feedClient *feedclient.Client,
	gigClient *gigclient.Client,
	redisClient *redis.Client,
	features config.FeatureFlags,
) *EventConsumer {
	return &EventConsumer{
		cfg:          cfg,
		notifService: notifService,
		userClient:   userClient,
		feedClient:   feedClient,
		gigClient:    gigClient,
		redis:        redisClient,
		features:     features,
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
		c.cfg.Subjects.ContentEvents,
		c.cfg.Subjects.VerificationEvents,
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
	case c.cfg.Subjects.ContentEvents:
		return c.handleContentCloudEvent(ctx, payload)
	case c.cfg.Subjects.VerificationEvents:
		return c.handleVerificationCloudEvent(ctx, payload)
	default:
		log.Printf("Unknown subject: %s", subject)
		return nil
	}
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
	case "pending",
		"accepted",
		"rejected",
		"denied",
		"withdrawn",
		"cancelled",
		"completed",
		"expired",
		"info":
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

type contentPublishedData struct {
	ContentID   string `json:"content_id"`
	CreatorID   string `json:"creator_id"`
	Visibility  string `json:"visibility"`
	State       string `json:"state"`
	ContentType string `json:"content_type"`
	GigID       string `json:"gig_id"`
	GigStatus   string `json:"gig_status"`
}

type verificationSelfieStatusData struct {
	EventID             string `json:"event_id"`
	UserID              string `json:"user_id"`
	AttemptID           string `json:"attempt_id"`
	VerificationType    string `json:"verification_type"`
	Status              string `json:"status"`
	FailureCode         string `json:"failure_code,omitempty"`
	SelfieCooldownUntil int64  `json:"selfie_cooldown_until,omitempty"`
	DeepLink            string `json:"deep_link"`
	Route               string `json:"route"`
	OccurredAt          int64  `json:"occurred_at"`
}

type verificationGovernmentIDStatusData struct {
	EventID          string `json:"event_id"`
	UserID           string `json:"user_id"`
	AttemptID        string `json:"attempt_id"`
	VerificationType string `json:"verification_type"`
	DocumentType     string `json:"document_type"`
	Status           string `json:"status"`
	FailureCode      string `json:"failure_code,omitempty"`
	DeepLink         string `json:"deep_link"`
	Route            string `json:"route"`
	OccurredAt       int64  `json:"occurred_at"`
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
		data.EventID = firstNonEmpty(data.EventID, ce.ID)
		return c.handleInteractionLike(ctx, data)
	case interactionEventTypeCommentCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		data.EventID = firstNonEmpty(data.EventID, ce.ID)
		return c.handleInteractionComment(ctx, data)
	case interactionEventTypeMentionCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		data.EventID = firstNonEmpty(data.EventID, ce.ID)
		return c.handleInteractionMention(ctx, data)
	case interactionEventTypeReplyCreated:
		var data interactionCommentData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		data.EventID = firstNonEmpty(data.EventID, ce.ID)
		return c.handleInteractionReply(ctx, data)
	case interactionEventTypeShareCreated:
		var data interactionShareData
		if err := json.Unmarshal(ce.Data, &data); err != nil {
			return err
		}
		data.EventID = firstNonEmpty(data.EventID, ce.ID)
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
	dataMap := map[string]string{
		"content_id": data.ContentID,
		"type":       "like",
		"event_id":   data.EventID,
	}
	actorDisplayName := c.applyActorIdentity(
		ctx,
		dataMap,
		userUUID,
		data.DisplayName,
		data.Username,
		data.AvatarURL,
	)
	if data.ThumbnailURL != "" {
		dataMap["thumbnail_url"] = data.ThumbnailURL
	}
	body := withActorOrFallback(actorDisplayName, "%s liked your video", "Your video was liked")
	if err := c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeLike,
		"New like", body,
		dataMap, userUUID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return nil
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
	body := strings.TrimSpace(data.Content)
	dataMap := map[string]string{
		"content_id": data.ContentID,
		"comment_id": data.CommentID,
		"type":       "comment",
		"event_id":   data.EventID,
	}
	actorName := c.applyActorIdentity(
		ctx,
		dataMap,
		userUUID,
		data.DisplayName,
		data.Username,
		data.AvatarURL,
	)
	if data.ThumbnailURL != "" {
		dataMap["thumbnail_url"] = data.ThumbnailURL
	}
	if err := c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeComment,
		withActorOrFallback(actorName, "New comment from %s", "New comment"), body,
		dataMap, userUUID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return nil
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
	body := strings.TrimSpace(data.Content)
	for _, mentionedUserID := range data.MentionedUserIDs {
		mentionedUUID, parseErr := uuid.Parse(mentionedUserID)
		if parseErr != nil || mentionedUUID == actorID {
			continue
		}
		payload := map[string]string{
			"content_id": data.ContentID,
			"comment_id": data.CommentID,
			"type":       "mention",
			"event_id":   data.EventID,
		}
		c.applyActorIdentity(
			ctx,
			payload,
			actorID,
			data.DisplayName,
			data.Username,
			data.AvatarURL,
		)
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
	body := strings.TrimSpace(data.Content)
	payload := map[string]string{
		"content_id":        data.ContentID,
		"comment_id":        data.CommentID,
		"parent_comment_id": data.ParentID,
		"type":              "reply",
		"event_id":          data.EventID,
	}
	actorName := c.applyActorIdentity(
		ctx,
		payload,
		actorID,
		data.DisplayName,
		data.Username,
		data.AvatarURL,
	)
	if data.ThumbnailURL != "" {
		payload["thumbnail_url"] = data.ThumbnailURL
	}
	if err := c.notifService.CreateNotification(
		ctx, parentUUID, models.NotificationTypeReply,
		withActorOrFallback(actorName, "New reply from %s", "New reply"),
		body,
		payload, actorID, contentUUID, "video", models.PriorityNormal,
	); err != nil {
		return err
	}
	return nil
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
	dataMap := map[string]string{
		"content_id": data.ContentID,
		"platform":   data.Platform,
		"type":       "share",
		"event_id":   data.EventID,
	}
	actorName := c.applyActorIdentity(
		ctx,
		dataMap,
		userUUID,
		data.DisplayName,
		data.Username,
		data.AvatarURL,
	)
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
	return nil
}

// User event types (CloudEvents type field; unknown types are ignored for future compatibility)
const userEventTypeFollowCreated = "vihi.user.follow.created"
const userEventTypeUnfollowCreated = "vihi.user.unfollow.created"

// userFollowEventData is the CloudEvent data payload for follow events
type userFollowEventData struct {
	FollowerID          string `json:"follower_id"`
	FollowingID         string `json:"following_id"`
	EventID             string `json:"event_id,omitempty"`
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
	if ce.Type == userEventTypeUnfollowCreated {
		return nil
	}

	dataMap := map[string]string{
		"follower_id": data.FollowerID,
		"type":        "follow",
		"event_id":    ce.ID,
	}
	actorName := c.applyActorIdentity(
		ctx,
		dataMap,
		followerID,
		data.FollowerDisplayName,
		data.FollowerUsername,
		data.FollowerAvatarURL,
	)
	if err := c.notifService.CreateNotification(
		ctx, followingID, models.NotificationTypeFollow,
		"New follower", withActorOrFallback(actorName, "%s started following you", "You have a new follower"),
		dataMap, followerID, followingID, "user", models.PriorityHigh,
	); err != nil {
		return err
	}
	if isFollowerMilestone(data.FollowerCount) {
		milestonePayload := map[string]string{
			"type":            "milestone",
			"event_id":        ce.ID + ":milestone",
			"milestone_kind":  "followers",
			"milestone_value": strconv.FormatInt(data.FollowerCount, 10),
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
	return nil
}

// Chat event types (CloudEvents type field; unknown types ignored for future compatibility)
const chatEventTypeMessageSent = "vihi.chat.message.sent"

// chatMessageEventData is the CloudEvent data payload for message-sent
type chatMessageEventData struct {
	MessageID            string `json:"message_id"`
	EventID              string `json:"event_id,omitempty"`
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

func isWorkflowSmartMessageType(raw string) bool {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "MESSAGE_TYPE_SMART", "SMART", "MESSAGE_TYPE_WORKFLOW_EVENT", "WORKFLOW_EVENT":
		return true
	default:
		return false
	}
}

func normalizeWorkflowNotificationState(raw string) string {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	return strings.TrimPrefix(normalized, "gig_workflow_state_")
}

func notificationAmountSuffix(data map[string]string) string {
	label := notificationAmountLabel(data)
	if label == "" {
		return ""
	}
	return " for " + label
}

func notificationPriceSentence(data map[string]string) string {
	label := notificationAmountLabel(data)
	if label == "" {
		return ""
	}
	return " Price: " + label + "."
}

func notificationAmountLabel(data map[string]string) string {
	if data == nil {
		return ""
	}
	amount, err := strconv.ParseInt(strings.TrimSpace(data["amount"]), 10, 64)
	if err != nil || amount <= 0 {
		return ""
	}
	return formatNotificationAmount(amount, strings.TrimSpace(data["currency"]))
}

func formatNotificationAmount(amount int64, currency string) string {
	code := strings.ToUpper(strings.TrimSpace(currency))
	unit, err := xcurrency.ParseISO(code)
	if err != nil || unit.String() == "XXX" {
		if code != "" {
			return code + " " + groupDigits(strconv.FormatInt(amount, 10))
		}
		return groupDigits(strconv.FormatInt(amount, 10))
	}
	scale, _ := xcurrency.Standard.Rounding(unit)
	value := minorAmountString(amount, scale)
	switch code {
	case "INR":
		return "Rs. " + value
	case "USD":
		return "$" + value
	case "EUR":
		return "€" + value
	case "GBP":
		return "£" + value
	case "JPY":
		return "¥" + value
	default:
		return code + " " + value
	}
}

func minorAmountString(amount int64, scale int) string {
	if scale <= 0 {
		return groupDigits(strconv.FormatInt(amount, 10))
	}
	factor := int64(1)
	for i := 0; i < scale; i++ {
		factor *= 10
	}
	if factor <= 1 {
		return groupDigits(strconv.FormatInt(amount, 10))
	}
	whole := amount / factor
	fraction := amount % factor
	value := groupDigits(strconv.FormatInt(whole, 10))
	if fraction == 0 {
		return value
	}
	fractionText := strings.TrimRight(fmt.Sprintf("%0*d", scale, fraction), "0")
	if fractionText == "" {
		return value
	}
	return value + "." + fractionText
}

func groupDigits(value string) string {
	if len(value) <= 3 {
		return value
	}
	first := len(value) % 3
	if first == 0 {
		first = 3
	}
	var b strings.Builder
	b.WriteString(value[:first])
	for i := first; i < len(value); i += 3 {
		b.WriteByte(',')
		b.WriteString(value[i : i+3])
	}
	return b.String()
}

func workflowChatNotificationCopy(
	actorName string,
	data map[string]string,
	fallbackTitle string,
	fallbackBody string,
) (string, string) {
	title := firstNonEmpty(strings.TrimSpace(fallbackTitle), "Gig update")
	actorName = strings.TrimSpace(actorName)
	withActor := func(sentence string) string {
		if actorName == "" {
			return ""
		}
		return fmt.Sprintf("%s %s", actorName, sentence)
	}
	amountSuffix := notificationAmountSuffix(data)
	priceSentence := notificationPriceSentence(data)

	switch strings.TrimSpace(data["workflow_event_type"]) {
	case "workflow.not_paid_reported":
		return title, firstNonEmpty(
			withActor("reported the payment as not received. Support will review."),
			"Payment was reported as not received. Support will review.",
		)
	case "workflow.work_started":
		return title, firstNonEmpty(
			withActor("started the work."+priceSentence),
			"The work has started."+priceSentence,
		)
	case "workflow.start_reminder":
		return title, "Reminder: this gig is hired but has not started yet."
	case "workflow.price_proposed":
		return title, firstNonEmpty(
			withActor("proposed a new price"+amountSuffix+"."),
			"A new price was proposed"+amountSuffix+".",
		)
	case "workflow.price_accepted":
		return title, firstNonEmpty(
			withActor("accepted the new price"+amountSuffix+"."),
			"The new price was agreed"+amountSuffix+".",
		)
	case "workflow.price_declined":
		return title, firstNonEmpty(
			withActor("kept the current price."),
			"The price change was declined.",
		)
	}

	switch normalizeWorkflowNotificationState(data["workflow_state"]) {
	case "awaiting_hire":
		return title, firstNonEmpty(withActor("accepted your quote"+amountSuffix+"."), "Your quote was accepted"+amountSuffix+".")
	case "awaiting_pro_start":
		return title, firstNonEmpty(withActor("hired you"+amountSuffix+". Request start when ready."), "You were hired"+amountSuffix+".")
	case "awaiting_start_approval":
		return title, firstNonEmpty(withActor("requested to start."+priceSentence), "Start was requested."+priceSentence)
	case "in_progress":
		return title, firstNonEmpty(withActor("approved the start"+amountSuffix+"."), "Start was approved"+amountSuffix+".")
	case "completion_requested":
		return title, firstNonEmpty(withActor("says the work is finished."+priceSentence), "Work is finished."+priceSentence)
	case "completed":
		return title, firstNonEmpty(withActor("confirmed the gig is complete."+priceSentence), "Gig completed."+priceSentence)
	case "cancelled_by_client", "cancelled_by_pro":
		return title, firstNonEmpty(withActor("cancelled this gig."+priceSentence), "The gig was cancelled."+priceSentence)
	case "cancellation_requested_by_client", "cancellation_requested_by_pro":
		return title, firstNonEmpty(withActor("requested cancellation."+priceSentence), "Cancellation was requested."+priceSentence)
	case "superseded":
		amount := notificationAmountLabel(data)
		if amount != "" {
			return title, firstNonEmpty(withActor("hired another pro. Your quote was "+amount+"."), "Another pro was hired. Your quote was "+amount+".")
		}
		return title, firstNonEmpty(withActor("hired another pro."), "Another pro was hired.")
	default:
		return title, firstNonEmpty(
			strings.TrimSpace(fallbackBody),
			strings.TrimSpace(data["message_preview"]),
			"Gig update",
		)
	}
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
	actorName := c.applyActorIdentity(
		ctx,
		data,
		senderID,
		event.SenderDisplayName,
		event.SenderUsername,
		event.SenderAvatarURL,
	)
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
	if isWorkflowSmartMessageType(event.MessageType) {
		notifType = models.NotificationTypeSmartMessage
		data["type"] = "smart_message"
		if event.GigID != "" {
			data["gig_id"] = event.GigID
		}
		applyWorkflowCardNotificationData(data, event.SmartCard)
		// Pre-format the amount so the i18n layer can localize push copy
		// without re-implementing currency formatting.
		if label := notificationAmountLabel(data); label != "" {
			data["amount_label"] = label
		}
	}
	body := strings.TrimSpace(event.MessagePreview)
	if body == "" {
		body = strings.TrimSpace(event.Content)
	}
	if notifType == models.NotificationTypeSmartMessage {
		title, body = workflowChatNotificationCopy(actorName, data, "Gig update", body)
	}
	data["message_preview"] = body
	if notifType == models.NotificationTypeSmartMessage {
		data["action_id"] = "OPEN_CHAT"
		data["action_deep_link"] = "vihi://chat/" + event.ConversationID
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
	log.Printf("[chat] notification created for event_id=%s", ce.ID)
	return nil
}

func isWorkflowChatNotification(data map[string]string, event chatMessageEventData) bool {
	if !isWorkflowSmartMessageType(event.MessageType) {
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
	case "awaiting_hire", "awaiting_pro_start", "awaiting_start_approval", "in_progress", "completion_requested":
		return "pending"
	case "completed":
		return "completed"
	case "cancelled_by_client", "cancelled_by_pro":
		return "cancelled"
	case "superseded":
		return "rejected"
	case "cancellation_requested_by_client", "cancellation_requested_by_pro":
		return "info"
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
	// DiscardUnknown: newer services may add card fields before this consumer
	// is redeployed (and during rolling deploys); never drop the notification.
	unmarshal := protojson.UnmarshalOptions{DiscardUnknown: true}
	if err := unmarshal.Unmarshal([]byte(raw), card); err != nil {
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
	if eventType := strings.TrimSpace(card.GetWorkflowEventType()); eventType != "" {
		data["workflow_event_type"] = eventType
	}
	if workflowState := strings.TrimSpace(card.GetWorkflowState().String()); workflowState != "" {
		data["workflow_state"] = workflowState
		if mapped := workflowNotificationState(workflowState); mapped != "" {
			data["interaction_state"] = mapped
		}
	}
	if viewerRole := strings.TrimSpace(card.GetViewerRole().String()); viewerRole != "" {
		data["workflow_viewer_role"] = viewerRole
	}
	if stateLabel := strings.TrimSpace(card.GetStateLabel()); stateLabel != "" {
		data["workflow_state_label"] = stateLabel
	}
	if gigTitle := strings.TrimSpace(card.GetGigTitle()); gigTitle != "" {
		data["gig_title"] = gigTitle
	}
	if price := card.GetPrice(); price > 0 {
		data["amount"] = strconv.FormatInt(price, 10)
	}
	if currency := strings.TrimSpace(card.GetCurrency()); currency != "" {
		data["currency"] = currency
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

// gigEventPayload is the JSON payload for gig events (gig-service producer)
type gigEventPayload struct {
	Event              string   `json:"event"`
	EventID            string   `json:"event_id,omitempty"`
	WorkflowInstanceID string   `json:"workflow_instance_id,omitempty"`
	GigID              string   `json:"gig_id"`
	QuoteID            string   `json:"quote_id"`
	ConversationID     string   `json:"conversation_id"`
	ActorUsername      string   `json:"actor_username"`
	ActorAvatarURL     string   `json:"actor_avatar_url"`
	ThumbnailURL       string   `json:"thumbnail_url"`
	ClientID           string   `json:"client_id"`
	QuoterID           string   `json:"quoter_id"`
	HiredUserID        string   `json:"hired_user_id"`
	ProID              string   `json:"pro_id"`
	GigTitle           string   `json:"gig_title"`
	Amount             int64    `json:"amount"`
	Currency           string   `json:"currency"`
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
	if payload.ThumbnailURL != "" {
		data["thumbnail_url"] = payload.ThumbnailURL
	}
	if payload.ConversationID != "" {
		data["conversation_id"] = payload.ConversationID
	}
	if payload.Amount > 0 {
		data["amount"] = strconv.FormatInt(payload.Amount, 10)
	}
	if strings.TrimSpace(payload.Currency) != "" {
		data["currency"] = strings.TrimSpace(payload.Currency)
	}

	switch payload.Event {
	case gigEventCreated:
		if c.features.NewPostNotificationsEnabled && c.gigClient != nil && strings.TrimSpace(payload.GigID) != "" {
			gigs, err := c.gigClient.BatchGetGigsByGigIDs(ctx, []string{payload.GigID})
			if err != nil {
				log.Printf("[gig] content overlap lookup failed gig=%s: %v", payload.GigID, err)
			} else if gig := gigs[payload.GigID]; gig != nil && strings.TrimSpace(gig.GetContentId()) != "" {
				log.Printf("[gig] suppressing legacy new_gig_posting gig=%s content_id=%s", payload.GigID, gig.GetContentId())
				return nil
			}
		}
		clientID, err := uuid.Parse(payload.ClientID)
		if err != nil {
			return nil
		}
		return c.fanOutNewGigPostingPush(ctx, clientID, gigUUID, payload, data)

	case gigEventQuotePlaced:
		clientID, err := uuid.Parse(payload.ClientID)
		if err != nil || payload.QuoterID == "" {
			return nil
		}
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		data["quote_status"] = "pending"
		actorName := c.applyActorIdentity(
			ctx,
			data,
			quoterID,
			"",
			payload.ActorUsername,
			payload.ActorAvatarURL,
		)
		if err := c.notifService.CreateNotification(
			ctx,
			clientID,
			models.NotificationTypeNewQuote,
			"Quote alert",
			withActorOrFallback(actorName, "%s sent a quote"+notificationAmountSuffix(data)+".", "Someone sent a quote"+notificationAmountSuffix(data)+"."),
			data,
			quoterID,
			gigUUID,
			"gig",
			models.PriorityHigh,
		); err != nil {
			return err
		}
		return nil

	case gigEventQuoteAccepted:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil || payload.ClientID == "" {
			return nil
		}
		clientID, _ := uuid.Parse(payload.ClientID)
		data["quote_status"] = "accepted"
		body := "Your quote was accepted" + notificationAmountSuffix(data) + "."
		data["quote_outcome_body"] = body
		c.applyActorIdentity(ctx, data, clientID, "", payload.ActorUsername, payload.ActorAvatarURL)
		if err := c.notifService.CreateNotification(
			ctx,
			quoterID,
			models.NotificationTypeQuoteAccepted,
			"Quote accepted",
			body,
			data,
			clientID,
			gigUUID,
			"gig",
			models.PriorityHigh,
		); err != nil {
			return err
		}
		return nil

	case gigEventQuoteRejected:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		clientID, _ := uuid.Parse(payload.ClientID)
		body := "Your quote" + notificationAmountSuffix(data) + " was declined."
		if payload.QuotaRefunded {
			body = "Your quote" + notificationAmountSuffix(data) + " was declined. Your quote quota was refunded."
		}
		data["quote_status"] = "rejected"
		data["quote_outcome_body"] = body
		c.applyActorIdentity(ctx, data, clientID, "", payload.ActorUsername, payload.ActorAvatarURL)
		if err := c.notifService.CreateNotification(
			ctx,
			quoterID,
			models.NotificationTypeQuoteRejected,
			"Quote declined",
			body,
			data,
			clientID,
			gigUUID,
			"gig",
			models.PriorityNormal,
		); err != nil {
			return err
		}
		return nil

	case gigEventQuoteWithdrawn:
		return nil

	case gigEventHired:
		proID := firstNonEmpty(payload.HiredUserID, payload.ProID, payload.QuoterID)
		proUUID, err := uuid.Parse(proID)
		if err != nil {
			return nil
		}
		clientID, _ := uuid.Parse(payload.ClientID)
		actorName := c.applyActorIdentity(ctx, data, clientID, "", payload.ActorUsername, payload.ActorAvatarURL)
		body := firstNonEmpty(
			withActorOrFallback(actorName, "%s hired you"+notificationAmountSuffix(data)+".", ""),
			"You were hired"+notificationAmountSuffix(data)+".",
		)
		if err := c.notifService.CreateNotification(
			ctx,
			proUUID,
			models.NotificationTypeHired,
			"Hired",
			body,
			data,
			clientID,
			gigUUID,
			"gig",
			models.PriorityHigh,
		); err != nil {
			return err
		}
		return nil

	case gigEventCompleted:
		proID := firstNonEmpty(payload.ProID, payload.HiredUserID, payload.QuoterID)
		proUUID, err := uuid.Parse(proID)
		if err != nil {
			return nil
		}
		clientID, _ := uuid.Parse(payload.ClientID)
		actorName := c.applyActorIdentity(ctx, data, clientID, "", payload.ActorUsername, payload.ActorAvatarURL)
		body := firstNonEmpty(
			withActorOrFallback(actorName, "%s confirmed the gig is complete."+notificationPriceSentence(data), ""),
			"The gig is complete."+notificationPriceSentence(data),
		)
		if err := c.notifService.CreateNotification(
			ctx,
			proUUID,
			models.NotificationTypeGigCompleted,
			"Gig completed",
			body,
			data,
			clientID,
			gigUUID,
			"gig",
			models.PriorityHigh,
		); err != nil {
			return err
		}
		return nil

	case gigEventCancelled:
		clientID, _ := uuid.Parse(payload.ClientID)
		actorID := clientID
		recipientID := firstNonEmpty(payload.ProID, payload.HiredUserID, payload.QuoterID)
		if strings.EqualFold(strings.TrimSpace(payload.CancelledBy), "pro") {
			recipientID = payload.ClientID
			actorID, _ = uuid.Parse(firstNonEmpty(payload.ProID, payload.HiredUserID, payload.QuoterID))
		}
		recipientUUID, err := uuid.Parse(recipientID)
		if err != nil {
			return nil
		}
		actorName := c.applyActorIdentity(ctx, data, actorID, "", payload.ActorUsername, payload.ActorAvatarURL)
		body := firstNonEmpty(
			withActorOrFallback(actorName, "%s cancelled this gig."+notificationPriceSentence(data), ""),
			"This gig was cancelled."+notificationPriceSentence(data),
		)
		if err := c.notifService.CreateNotification(
			ctx,
			recipientUUID,
			models.NotificationTypeGigCancelled,
			"Gig cancelled",
			body,
			data,
			actorID,
			gigUUID,
			"gig",
			models.PriorityNormal,
		); err != nil {
			return err
		}
		return nil

	case gigEventQuotaRefunded:
		quoterID, err := uuid.Parse(payload.QuoterID)
		if err != nil {
			return nil
		}
		clientID, _ := uuid.Parse(payload.ClientID)
		data["quote_status"] = "refunded"
		c.applyActorIdentity(ctx, data, clientID, "", payload.ActorUsername, payload.ActorAvatarURL)
		if err := c.notifService.CreateNotification(
			ctx,
			quoterID,
			models.NotificationTypeQuotaRefunded,
			"Quote quota refunded",
			"Your quote quota has been refunded.",
			data,
			clientID,
			gigUUID,
			"gig",
			models.PriorityNormal,
		); err != nil {
			return err
		}
		return nil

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
			actorName = actorNameFromFields(summary.DisplayName, summary.Username)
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

func (c *EventConsumer) handleContentCloudEvent(ctx context.Context, payload []byte) error {
	if !c.features.NewPostNotificationsEnabled || c.feedClient == nil {
		return nil
	}
	var envelope cloudEventEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return err
	}
	if strings.TrimSpace(envelope.Type) != "content.published" {
		return nil
	}

	var data contentPublishedData
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		return err
	}
	contentID := strings.TrimSpace(data.ContentID)
	if contentID == "" {
		return nil
	}
	isGig := strings.TrimSpace(data.GigID) != "" || strings.EqualFold(strings.TrimSpace(data.ContentType), "gig_post")
	followingLimit := int32(300)
	interestLimit := int32(0)
	totalLimit := int32(300)
	if c.features.NewPostNotificationsEnableInterestLane {
		interestLimit = 100
		totalLimit = 350
	}
	if isGig {
		// Gigs fan out aggressively to nearby users: give the interest budget and
		// the overall cap room for the geo lane that feed-service adds.
		interestLimit = 150
		totalLimit = 1000
	}

	recipientsResp, err := c.feedClient.GetNotificationRecipientsForContent(ctx, contentID, followingLimit, interestLimit, totalLimit)
	if err != nil {
		return err
	}
	if recipientsResp == nil || len(recipientsResp.GetRecipients()) == 0 {
		return nil
	}

	preview, err := c.feedClient.GetFeedItemByContentID(ctx, contentID)
	if err != nil {
		return err
	}

	creatorRaw := strings.TrimSpace(data.CreatorID)
	if creatorRaw == "" && preview != nil {
		creatorRaw = strings.TrimSpace(preview.CreatorID)
	}
	creatorID, _ := uuid.Parse(creatorRaw)
	targetID, _ := uuid.Parse(contentID)
	notifType := models.NotificationTypeNewPost
	targetType := "video"
	title, body := newPostCopy(preview, c.features.NewPostNotificationsEnableInterestLane)
	if isGig {
		notifType = models.NotificationTypeNewGigPosting
		targetType = "gig"
		title, body = newGigCopy(preview)
	}

	for _, recipient := range recipientsResp.GetRecipients() {
		if recipient == nil || strings.TrimSpace(recipient.GetUserId()) == "" {
			continue
		}
		userID, err := uuid.Parse(recipient.GetUserId())
		if err != nil || userID == uuid.Nil || (creatorID != uuid.Nil && userID == creatorID) {
			continue
		}
		shouldSend, prefErr := c.notifService.ShouldSendNotification(ctx, userID, notifType)
		if prefErr != nil {
			return prefErr
		}
		if !shouldSend {
			continue
		}
		lane := notificationLaneLabel(recipient.GetLane())
		var rollback func()
		var reserveErr error
		if isGig {
			rollback, reserveErr = c.reserveNewGigDelivery(ctx, userID, creatorID, lane)
		} else {
			rollback, reserveErr = c.reserveNewPostDelivery(ctx, userID, creatorID, lane)
		}
		if reserveErr != nil {
			return reserveErr
		}
		if rollback == nil {
			continue
		}

		metadata := map[string]string{
			"event_id":        "content:" + contentID,
			"type":            targetType,
			"content_id":      contentID,
			"delivery_lane":   lane,
			"score":           fmt.Sprintf("%.4f", recipient.GetScore()),
			"model_version":   recipientsResp.GetModelVersion(),
			"message_preview": strings.TrimSpace(body),
		}
		if creatorID != uuid.Nil {
			metadata["creator_id"] = creatorID.String()
		}
		if strings.TrimSpace(data.GigID) != "" {
			metadata["gig_id"] = strings.TrimSpace(data.GigID)
		}
		if strings.TrimSpace(data.GigStatus) != "" {
			metadata["gig_status"] = strings.TrimSpace(data.GigStatus)
		}
		if preview != nil {
			if preview.CreatorHandle != "" {
				metadata["actor_username"] = preview.CreatorHandle
			}
			if preview.CreatorName != "" {
				metadata["actor_display_name"] = preview.CreatorName
			}
			if preview.CreatorAvatar != "" {
				metadata["actor_avatar_url"] = preview.CreatorAvatar
			}
			if preview.ThumbnailURL != "" {
				metadata["thumbnail_url"] = preview.ThumbnailURL
			}
			if preview.Body != "" {
				metadata["body"] = preview.Body
			}
			if preview.GigTitle != "" {
				metadata["gig_title"] = preview.GigTitle
			}
			if preview.GigType != "" {
				metadata["gig_type"] = preview.GigType
			}
		}

		if err := c.notifService.CreateNotification(
			ctx,
			userID,
			notifType,
			title,
			body,
			metadata,
			creatorID,
			targetID,
			targetType,
			models.PriorityNormal,
		); err != nil {
			rollback()
			return err
		}
	}

	return nil
}

func (c *EventConsumer) handleVerificationCloudEvent(ctx context.Context, payload []byte) error {
	var envelope cloudEventEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return err
	}
	switch strings.TrimSpace(envelope.Type) {
	case "vihi.verification.selfie.status_changed":
		return c.handleSelfieVerificationCloudEvent(ctx, envelope)
	case "vihi.verification.government_id.status_changed":
		return c.handleGovernmentIDVerificationCloudEvent(ctx, envelope)
	default:
		return nil
	}
}

func (c *EventConsumer) handleSelfieVerificationCloudEvent(ctx context.Context, envelope cloudEventEnvelope) error {
	var data verificationSelfieStatusData
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		return err
	}
	if strings.TrimSpace(data.VerificationType) != "selfie_liveness" {
		return nil
	}
	userID, err := uuid.Parse(strings.TrimSpace(data.UserID))
	if err != nil || userID == uuid.Nil {
		return nil
	}
	attemptID, _ := uuid.Parse(strings.TrimSpace(data.AttemptID))
	status := strings.TrimSpace(data.Status)
	title, body := verificationSelfieCopy(status, data.SelfieCooldownUntil)
	eventID := strings.TrimSpace(data.EventID)
	if eventID == "" {
		eventID = strings.TrimSpace(envelope.ID)
	}
	if eventID == "" {
		eventID = "selfie:" + strings.TrimSpace(data.AttemptID) + ":" + status
	}
	metadata := map[string]string{
		"event_id":          eventID,
		"type":              models.NotificationTypeSelfieVerification,
		"verification_type": "selfie_liveness",
		"status":            status,
		"push_title":        title,
		"push_body":         body,
		"body_fallback":     body,
		"route":             "identity_verification",
		"deep_link":         firstNonEmpty(data.DeepLink, "vihi://settings/identity-verification"),
		"action_id":         "OPEN_IDENTITY_VERIFICATION",
		"action_deep_link":  firstNonEmpty(data.DeepLink, "vihi://settings/identity-verification"),
	}
	if data.AttemptID != "" {
		metadata["attempt_id"] = data.AttemptID
	}
	if data.FailureCode != "" {
		metadata["failure_code"] = data.FailureCode
	}
	if data.SelfieCooldownUntil > 0 {
		metadata["selfie_cooldown_until"] = strconv.FormatInt(data.SelfieCooldownUntil, 10)
	}
	return c.notifService.CreateNotification(
		ctx,
		userID,
		models.NotificationTypeSelfieVerification,
		title,
		body,
		metadata,
		uuid.Nil,
		attemptID,
		"verification",
		models.PriorityHigh,
	)
}

func (c *EventConsumer) handleGovernmentIDVerificationCloudEvent(ctx context.Context, envelope cloudEventEnvelope) error {
	var data verificationGovernmentIDStatusData
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		return err
	}
	if strings.TrimSpace(data.VerificationType) != "government_id" {
		return nil
	}
	userID, err := uuid.Parse(strings.TrimSpace(data.UserID))
	if err != nil || userID == uuid.Nil {
		return nil
	}
	attemptID, _ := uuid.Parse(strings.TrimSpace(data.AttemptID))
	status := strings.TrimSpace(data.Status)
	title, body := verificationGovernmentIDCopy(status)
	eventID := strings.TrimSpace(data.EventID)
	if eventID == "" {
		eventID = strings.TrimSpace(envelope.ID)
	}
	if eventID == "" {
		eventID = "government_id:" + strings.TrimSpace(data.AttemptID) + ":" + status
	}
	metadata := map[string]string{
		"event_id":          eventID,
		"type":              models.NotificationTypeGovernmentIDVerification,
		"verification_type": "government_id",
		"document_type":     firstNonEmpty(data.DocumentType, "aadhaar"),
		"status":            status,
		"push_title":        title,
		"push_body":         body,
		"body_fallback":     body,
		"route":             "identity_verification",
		"deep_link":         firstNonEmpty(data.DeepLink, "vihi://settings/identity-verification"),
		"action_id":         "OPEN_IDENTITY_VERIFICATION",
		"action_deep_link":  firstNonEmpty(data.DeepLink, "vihi://settings/identity-verification"),
	}
	if data.AttemptID != "" {
		metadata["attempt_id"] = data.AttemptID
	}
	if data.FailureCode != "" {
		metadata["failure_code"] = data.FailureCode
	}
	return c.notifService.CreateNotification(
		ctx,
		userID,
		models.NotificationTypeGovernmentIDVerification,
		title,
		body,
		metadata,
		uuid.Nil,
		attemptID,
		"verification",
		models.PriorityHigh,
	)
}

func verificationSelfieCopy(status string, cooldownUntil int64) (string, string) {
	switch strings.TrimSpace(status) {
	case "verified":
		return "Congratulations, your selfie is verified", "You can now quote on gigs safely."
	case "rejected", "failed":
		if cooldownUntil > 0 {
			return "Oops, we could not verify your selfie", "Please wait a little before trying again."
		}
		return "Oops, we could not verify your selfie", "Please try again with one clear face in good light."
	default:
		return "Selfie verification updated", "Open identity verification to see the latest status."
	}
}

func verificationGovernmentIDCopy(status string) (string, string) {
	switch strings.TrimSpace(status) {
	case "verified":
		return "Aadhaar verified", "You’re all set to keep quoting on gigs with a verified identity."
	case "rejected", "failed":
		return "Oops, we could not verify your Aadhaar", "Please try again and complete the identity check."
	case "expired", "cancelled":
		return "Aadhaar verification was not completed", "You can start again when you are ready."
	default:
		return "Aadhaar verification updated", "Open identity verification to see the latest status."
	}
}

func notificationLaneLabel(lane feedv1.NotificationRecipientLane) string {
	switch lane {
	case feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_FOLLOWING:
		return "following"
	case feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_INTEREST:
		return "interest"
	case feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_GIG_NEARBY:
		return "gig_nearby"
	default:
		return "interest"
	}
}

func newPostCopy(preview *feedclient.FeedItem, interestLaneEnabled bool) (string, string) {
	if preview != nil {
		creator := actorNameFromFields(preview.CreatorName, preview.CreatorHandle)
		if strings.TrimSpace(preview.GigTitle) != "" {
			if creator != "" {
				return "New post", fmt.Sprintf("%s posted: %s", creator, preview.GigTitle)
			}
			return "New post", preview.GigTitle
		}
		if creator != "" {
			return "New post", fmt.Sprintf("%s posted something new.", creator)
		}
	}
	if interestLaneEnabled {
		return "New post", "A creator you may like posted something new."
	}
	return "New post", "Someone you follow posted something new."
}

func newGigCopy(preview *feedclient.FeedItem) (string, string) {
	if preview != nil {
		creator := actorNameFromFields(preview.CreatorName, preview.CreatorHandle)
		gigTitle := strings.TrimSpace(preview.GigTitle)
		if gigTitle != "" && creator != "" {
			return "New gig nearby", fmt.Sprintf("%s posted a gig: %s", creator, gigTitle)
		}
		if gigTitle != "" {
			return "New gig nearby", gigTitle
		}
		if creator != "" {
			return "New gig nearby", fmt.Sprintf("%s posted a new gig near you.", creator)
		}
	}
	return "New gig nearby", "A new gig was posted near you."
}

// deliveryBudget configures per-user daily caps and a per-creator cooldown for a
// fan-out notification category (new posts vs new gigs).
type deliveryBudget struct {
	namespace      string
	globalCap      int64
	defaultLaneCap int64
	laneCaps       map[string]int64
	cooldown       time.Duration
}

var newPostBudget = deliveryBudget{
	namespace:      "new_post",
	globalCap:      6,
	defaultLaneCap: 5,
	laneCaps:       map[string]int64{"interest": 2},
	cooldown:       12 * time.Hour,
}

// Gigs are time-sensitive and fan out aggressively to nearby users, so they get
// higher daily caps and a shorter per-poster cooldown than ordinary new posts.
var newGigBudget = deliveryBudget{
	namespace:      "new_gig",
	globalCap:      12,
	defaultLaneCap: 6,
	laneCaps:       map[string]int64{"interest": 4, "gig_nearby": 10},
	cooldown:       6 * time.Hour,
}

func (c *EventConsumer) reserveNewPostDelivery(ctx context.Context, userID, creatorID uuid.UUID, lane string) (func(), error) {
	return c.reserveDelivery(ctx, userID, creatorID, lane, newPostBudget)
}

func (c *EventConsumer) reserveNewGigDelivery(ctx context.Context, userID, creatorID uuid.UUID, lane string) (func(), error) {
	return c.reserveDelivery(ctx, userID, creatorID, lane, newGigBudget)
}

// reserveDelivery reserves one delivery slot against the user's daily caps and
// per-creator cooldown, returning a rollback to release the slot on failure, or
// a nil rollback when a cap/cooldown blocks the send.
func (c *EventConsumer) reserveDelivery(
	ctx context.Context,
	userID uuid.UUID,
	creatorID uuid.UUID,
	lane string,
	budget deliveryBudget,
) (func(), error) {
	if c.redis == nil || userID == uuid.Nil {
		return func() {}, nil
	}
	today := time.Now().UTC().Format("20060102")
	globalKey := fmt.Sprintf("notifications:%s:count:%s:all:%s", budget.namespace, userID.String(), today)
	laneKey := fmt.Sprintf("notifications:%s:count:%s:%s:%s", budget.namespace, userID.String(), lane, today)
	cooldownKey := ""
	if creatorID != uuid.Nil && budget.cooldown > 0 {
		cooldownKey = fmt.Sprintf("notifications:%s:cooldown:%s:%s", budget.namespace, userID.String(), creatorID.String())
	}

	release := func(keys []string, cooldown bool) func() {
		return func() {
			for _, key := range keys {
				if val, err := c.redis.Decr(ctx, key).Result(); err == nil && val <= 0 {
					_ = c.redis.Del(ctx, key).Err()
				}
			}
			if cooldown && cooldownKey != "" {
				_ = c.redis.Del(ctx, cooldownKey).Err()
			}
		}
	}

	incremented := make([]string, 0, 2)
	globalCount, err := c.redis.Incr(ctx, globalKey).Result()
	if err != nil {
		return nil, err
	}
	incremented = append(incremented, globalKey)
	if globalCount == 1 {
		_ = c.redis.Expire(ctx, globalKey, 48*time.Hour).Err()
	}
	if globalCount > budget.globalCap {
		release(incremented, false)()
		return nil, nil
	}

	laneCount, err := c.redis.Incr(ctx, laneKey).Result()
	if err != nil {
		release(incremented, false)()
		return nil, err
	}
	incremented = append(incremented, laneKey)
	if laneCount == 1 {
		_ = c.redis.Expire(ctx, laneKey, 48*time.Hour).Err()
	}
	laneCap := budget.defaultLaneCap
	if v, ok := budget.laneCaps[lane]; ok {
		laneCap = v
	}
	if laneCount > laneCap {
		release(incremented, false)()
		return nil, nil
	}

	if cooldownKey != "" {
		ok, err := c.redis.SetNX(ctx, cooldownKey, "1", budget.cooldown).Result()
		if err != nil {
			release(incremented, false)()
			return nil, err
		}
		if !ok {
			release(incremented, false)()
			return nil, nil
		}
		return release(incremented, true), nil
	}
	return release(incremented, false), nil
}

func deriveDurableName(base, subject string) string {
	switch subject {
	case "vihi.user.events.v1":
		return base + "-user"
	case "vihi.chat.events.v1":
		return base + "-chat"
	case "vihi.gig.events.v1":
		return base + "-gig"
	case "vihi.content.events.v1":
		return base + "-content"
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
	case "vihi.content.events.v1":
		return "CONTENT_EVENTS", nil
	case "vihi.verification.events.v1":
		return "VERIFICATION_EVENTS", nil
	default:
		return "", fmt.Errorf("unknown stream for subject %q", subject)
	}
}

func actorNameFromFields(displayName, username string) string {
	if v := notificationDisplayName(displayName); v != "" {
		return v
	}
	if v := strings.TrimSpace(username); v != "" {
		return v
	}
	return ""
}

func (c *EventConsumer) applyActorIdentity(
	ctx context.Context,
	data map[string]string,
	actorID uuid.UUID,
	displayName,
	username,
	avatarURL string,
) string {
	resolvedDisplayName, resolvedUsername, resolvedAvatarURL := c.resolveActorIdentity(
		ctx,
		actorID,
		displayName,
		username,
		avatarURL,
	)
	if resolvedDisplayName != "" {
		data["actor_display_name"] = resolvedDisplayName
	}
	if resolvedUsername != "" {
		data["actor_username"] = resolvedUsername
	}
	if resolvedAvatarURL != "" {
		data["actor_avatar_url"] = resolvedAvatarURL
	}
	return actorNameFromFields(resolvedDisplayName, resolvedUsername)
}

func (c *EventConsumer) resolveActorIdentity(
	ctx context.Context,
	actorID uuid.UUID,
	displayName,
	username,
	avatarURL string,
) (string, string, string) {
	resolvedDisplayName := actorNameFromFields(displayName, username)
	resolvedUsername := strings.TrimSpace(username)
	resolvedAvatarURL := strings.TrimSpace(avatarURL)
	if actorID == uuid.Nil || c.userClient == nil {
		return resolvedDisplayName, resolvedUsername, resolvedAvatarURL
	}
	if resolvedDisplayName != "" && resolvedUsername != "" && resolvedAvatarURL != "" {
		return resolvedDisplayName, resolvedUsername, resolvedAvatarURL
	}
	summary := c.cachedUserSummary(ctx, actorID)
	if summary == nil {
		return resolvedDisplayName, resolvedUsername, resolvedAvatarURL
	}
	if resolvedDisplayName == "" {
		resolvedDisplayName = actorNameFromFields(summary.DisplayName, summary.Username)
	}
	if resolvedUsername == "" {
		resolvedUsername = strings.TrimSpace(summary.Username)
	}
	if resolvedAvatarURL == "" {
		resolvedAvatarURL = strings.TrimSpace(summary.AvatarURL)
	}
	return resolvedDisplayName, resolvedUsername, resolvedAvatarURL
}

func (c *EventConsumer) cachedUserSummary(
	ctx context.Context,
	actorID uuid.UUID,
) *userclient.UserSummary {
	if actorID == uuid.Nil || c.userClient == nil {
		return nil
	}
	now := time.Now()
	c.summaryMu.Lock()
	if cached, ok := c.summaryCache[actorID]; ok && cached.summary != nil && now.Before(cached.expiresAt) {
		summary := cached.summary
		c.summaryMu.Unlock()
		return summary
	}
	c.summaryMu.Unlock()

	summary, err := c.userClient.GetUserSummary(ctx, actorID)
	if err != nil || summary == nil {
		if err != nil {
			log.Printf("[notif] actor summary lookup failed actor=%s: %v", actorID, err)
		}
		return nil
	}

	c.summaryMu.Lock()
	if c.summaryCache == nil {
		c.summaryCache = make(map[uuid.UUID]cachedUserSummary)
	}
	c.summaryCache[actorID] = cachedUserSummary{
		summary:   summary,
		expiresAt: now.Add(actorSummaryCacheTTL),
	}
	c.summaryMu.Unlock()
	return summary
}

func notificationDisplayName(displayName string) string {
	trimmed := strings.TrimSpace(displayName)
	if trimmed == "" {
		return ""
	}
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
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
