package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

type subjectSubscription struct {
	sub     *nats.Subscription
	subject string
	durable string
}

// EventConsumer consumes events from JetStream and creates notifications
type EventConsumer struct {
	nc           *nats.Conn
	js           nats.JetStreamContext
	subs         []subjectSubscription
	notifService *service.NotificationService
	cfg          *config.NATSConfig
}

// NewEventConsumer creates a new event consumer
func NewEventConsumer(
	cfg *config.NATSConfig,
	notifService *service.NotificationService,
) *EventConsumer {
	return &EventConsumer{
		cfg:          cfg,
		notifService: notifService,
	}
}

// Start starts consuming messages from all subjects
func (c *EventConsumer) Start(ctx context.Context) error {
	subjects := []string{
		c.cfg.Subjects.InteractionEvents,
		c.cfg.Subjects.UserEvents,
		c.cfg.Subjects.VideoEvents,
		c.cfg.Subjects.ChatEvents,
		c.cfg.Subjects.JobEvents,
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
	case c.cfg.Subjects.JobEvents:
		return c.handleJobEvent(ctx, payload)
	default:
		log.Printf("Unknown subject: %s", subject)
		return nil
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
	VideoID      string `json:"video_id"`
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
	VideoID          string   `json:"video_id"`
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
	VideoID      string `json:"video_id"`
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
	videoUUID, err := uuid.Parse(data.VideoID)
	if err != nil {
		return err
	}
	if ownerUUID == userUUID {
		return nil
	}
	actorDisplayName := actorNameFromFields(data.DisplayName, data.Username)
	dataMap := map[string]string{
		"video_id":           data.VideoID,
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
	dataMap["action_deep_link"] = "vihi://video/" + data.VideoID
	body := withActorOrFallback(actorDisplayName, "%s liked your video", "Your video was liked")
	return c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeLike,
		"New like", body,
		dataMap, userUUID, videoUUID, "video", models.PriorityNormal,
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
	videoUUID, err := uuid.Parse(data.VideoID)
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
		"video_id":           data.VideoID,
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
	dataMap["action_deep_link"] = "vihi://video/" + data.VideoID
	return c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeComment,
		withActorOrFallback(actorName, "New comment from %s", "New comment"), body,
		dataMap, userUUID, videoUUID, "video", models.PriorityNormal,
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
	videoUUID, err := uuid.Parse(data.VideoID)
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
			"video_id":           data.VideoID,
			"comment_id":         data.CommentID,
			"type":               "mention",
			"event_id":           data.EventID,
			"actor_display_name": actorNameFromFields(data.DisplayName, data.Username),
			"action_id":          "OPEN_VIDEO",
			"action_deep_link":   "vihi://video/" + data.VideoID,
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
			payload, actorID, videoUUID, "video", models.PriorityNormal,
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
	videoUUID, err := uuid.Parse(data.VideoID)
	if err != nil {
		return err
	}
	body := data.Content
	if len(body) > 100 {
		body = body[:100] + "..."
	}
	payload := map[string]string{
		"video_id":           data.VideoID,
		"comment_id":         data.CommentID,
		"parent_comment_id":  data.ParentID,
		"type":               "reply",
		"event_id":           data.EventID,
		"actor_display_name": actorNameFromFields(data.DisplayName, data.Username),
		"action_id":          "OPEN_VIDEO",
		"action_deep_link":   "vihi://video/" + data.VideoID,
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
	return c.notifService.CreateNotification(
		ctx, parentUUID, models.NotificationTypeReply,
		withActorOrFallback(actorName, "New reply from %s", "New reply"),
		body,
		payload, actorID, videoUUID, "video", models.PriorityNormal,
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
	videoUUID, err := uuid.Parse(data.VideoID)
	if err != nil {
		return err
	}
	if ownerUUID == userUUID {
		return nil
	}
	actorName := actorNameFromFields(data.DisplayName, data.Username)
	dataMap := map[string]string{
		"video_id":           data.VideoID,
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
	return c.notifService.CreateNotification(
		ctx, ownerUUID, models.NotificationTypeTrending,
		"Video shared", withActorOrFallback(actorName, "%s shared your video", "Your video was shared"),
		dataMap, userUUID, videoUUID, "video", models.PriorityNormal,
	)
}

// User event types (CloudEvents type field; unknown types are ignored for future compatibility)
const userEventTypeFollowCreated = "vihi.user.follow.created"
const userEventTypeUnfollowCreated = "vihi.user.unfollow.created"

// userFollowEventData is the CloudEvent data payload for follow events
type userFollowEventData struct {
	FollowerID          string `json:"follower_id"`
	FollowingID         string `json:"following_id"`
	FollowerDisplayName string `json:"follower_display_name,omitempty"`
	FollowerUsername    string `json:"follower_username,omitempty"`
	FollowerAvatarURL   string `json:"follower_avatar_url,omitempty"`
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
		_ = c.notifService.PatchNotificationData(ctx, followerID, models.NotificationTypeFollow, &followingID, nil, map[string]string{
			"i_follow_actor": "false",
		})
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
	JobID   string `json:"job_id"`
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
	return c.notifService.CreateNotification(
		ctx, userID, models.NotificationTypeVideoReady,
		"Video ready", "Your video is ready to watch",
		dataMap, uuid.Nil, videoID, "video", models.PriorityHigh,
	)
}

// Chat event types (CloudEvents type field; unknown types ignored for future compatibility)
const chatEventTypeMessageSent = "vihi.chat.message.sent"

// chatMessageEventData is the CloudEvent data payload for message-sent
type chatMessageEventData struct {
	MessageID         string `json:"message_id"`
	ConversationID    string `json:"conversation_id"`
	SenderID          string `json:"sender_id"`
	SenderDisplayName string `json:"sender_display_name"`
	SenderUsername    string `json:"sender_username"`
	SenderAvatarURL   string `json:"sender_avatar_url"`
	RecipientID       string `json:"recipient_id"`
	Content           string `json:"content"`
	MessagePreview    string `json:"message_preview"`
	ThumbnailURL      string `json:"thumbnail_url"`
	MessageType       string `json:"message_type"`
	SmartType         string `json:"smart_message_type"`
	SmartPayload      string `json:"smart_message_payload"`
	JobID             string `json:"job_id"`
	Timestamp         int64  `json:"timestamp"`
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
	log.Printf("[chat] processing message_sent event_id=%s recipient=%s sender=%s conversation=%s",
		ce.ID, recipientID, senderID, event.ConversationID)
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
	notifType := models.NotificationTypeMessage
	title := withActorOrFallback(actorName, "New message from %s", "New message")
	if strings.EqualFold(event.MessageType, "MESSAGE_TYPE_SMART") || strings.EqualFold(event.MessageType, "smart") {
		notifType = models.NotificationTypeSmartMessage
		title = withActorOrFallback(actorName, "New update from %s", "New update")
		data["type"] = "smart_message"
		if event.JobID != "" {
			data["job_id"] = event.JobID
		}
		if event.SmartType != "" {
			data["smart_message_type"] = event.SmartType
		}
		if event.SmartPayload != "" {
			data["smart_message_payload"] = event.SmartPayload
			var payloadData map[string]interface{}
			if err := json.Unmarshal([]byte(event.SmartPayload), &payloadData); err == nil {
				if rawState, ok := payloadData["action_state"]; ok {
					if stateValue, ok := rawState.(string); ok {
						data["action_state"] = stateValue
					}
				}
				if rawActions, ok := payloadData["available_actions"]; ok {
					switch t := rawActions.(type) {
					case []interface{}:
						actions := make([]string, 0, len(t))
						for _, item := range t {
							if actionValue, ok := item.(string); ok {
								actionValue = strings.TrimSpace(actionValue)
								if actionValue != "" {
									actions = append(actions, actionValue)
								}
							}
						}
						if len(actions) > 0 {
							data["available_actions"] = strings.Join(actions, ",")
						}
					case string:
						data["available_actions"] = t
					}
				}
				if rawPrimary, ok := payloadData["primary_action_id"]; ok {
					if primaryValue, ok := rawPrimary.(string); ok {
						data["primary_action_id"] = primaryValue
					}
				}
				if rawSecondary, ok := payloadData["secondary_action_id"]; ok {
					if secondaryValue, ok := rawSecondary.(string); ok {
						data["secondary_action_id"] = secondaryValue
					}
				}
			}
		}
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
		data["action_deep_link"] = "vihi://chat/conversation/" + event.ConversationID
	}
	err = c.notifService.CreateNotification(
		ctx, recipientID, notifType,
		title, body,
		data, senderID, uuid.Nil, "message", models.PriorityHigh,
	)
	if err != nil {
		log.Printf("[chat] CreateNotification failed event_id=%s recipient=%s: %v", ce.ID, recipientID, err)
		return err
	}
	log.Printf("[chat] notification created for event_id=%s recipient=%s", ce.ID, recipientID)
	return nil
}

// Job event types (published by job-service to vihi.job.events.v1)
const (
	jobEventBidPlaced     = "job.bid.placed"
	jobEventBidAccepted   = "job.bid.accepted"
	jobEventBidRejected   = "job.bid.rejected"
	jobEventHired         = "job.hired"
	jobEventCompleted     = "job.completed"
	jobEventCancelled     = "job.cancelled"
	jobEventQuotaRefunded = "job.quota_refunded"
	jobEventBidWithdrawn  = "job.bid.withdrawn"
)

// jobEventPayload is the JSON payload for job events (job-service producer)
type jobEventPayload struct {
	Event             string   `json:"event"`
	JobID             string   `json:"job_id"`
	BidID             string   `json:"bid_id"`
	ConversationID    string   `json:"conversation_id"`
	ActorUsername     string   `json:"actor_username"`
	ActorAvatarURL    string   `json:"actor_avatar_url"`
	ThumbnailURL      string   `json:"thumbnail_url"`
	PosterID          string   `json:"poster_id"`
	BidderID          string   `json:"bidder_id"`
	HiredUserID       string   `json:"hired_user_id"`
	WorkerID          string   `json:"worker_id"`
	JobTitle          string   `json:"job_title"`
	Amount            int64    `json:"amount"`
	QuotaRefunded     bool     `json:"quota_refunded"`
	RejectedBidderIDs []string `json:"rejected_bidder_ids"`
	CancelledBy       string   `json:"cancelled_by"`
}

func (c *EventConsumer) handleJobEvent(ctx context.Context, raw []byte) error {
	var payload jobEventPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		log.Printf("[job] failed to unmarshal job event: %v", err)
		return err
	}
	jobUUID, _ := uuid.Parse(payload.JobID)
	data := map[string]string{"job_id": payload.JobID, "type": "job"}
	if payload.BidID != "" {
		data["bid_id"] = payload.BidID
	}
	if payload.JobTitle != "" {
		data["job_title"] = payload.JobTitle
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

	switch payload.Event {
	case jobEventBidPlaced:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil || payload.BidderID == "" {
			return nil
		}
		bidderID, err := uuid.Parse(payload.BidderID)
		if err != nil {
			return nil
		}
		actorName := actorNameFromFields(payload.ActorUsername, payload.ActorUsername)
		if payload.Amount > 0 {
			data["amount"] = strconv.FormatInt(payload.Amount, 10)
		}
		data["action_id"] = "OPEN_JOB"
		data["action_deep_link"] = "vihi://job/" + payload.JobID
		data["action_state"] = "pending"
		data["available_actions"] = "ACCEPT_BID,DENY_BID"
		data["primary_action_id"] = "ACCEPT_BID"
		data["secondary_action_id"] = "DENY_BID"
		data["primary_action_label"] = "Accept"
		data["secondary_action_label"] = "Deny"
		return c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeNewBid,
			"New bid", withActorOrFallback(actorName, "%s placed a bid on your job", "A bid was placed on your job"),
			data, bidderID, jobUUID, "job", models.PriorityHigh)

	case jobEventBidAccepted:
		bidderID, err := uuid.Parse(payload.BidderID)
		if err != nil || payload.PosterID == "" {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		data["action_state"] = "accepted"
		data["available_actions"] = "OPEN_CHAT"
		data["primary_action_id"] = "OPEN_CHAT"
		data["primary_action_label"] = "Chat"

		// Update the poster's original NEW_BID notification to reflect the accepted state
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, &bidderID, &jobUUID, map[string]string{
			"action_state":      "accepted",
			"available_actions": "OPEN_CHAT",
			"primary_action_id": "OPEN_CHAT",
		})

		if payload.ConversationID != "" {
			data["conversation_id"] = payload.ConversationID
			data["action_id"] = "OPEN_CHAT"
			data["action_deep_link"] = "vihi://chat/conversation/" + payload.ConversationID
		} else {
			data["action_id"] = "OPEN_JOB"
			data["action_deep_link"] = "vihi://job/" + payload.JobID
		}
		return c.notifService.CreateNotification(ctx, bidderID, models.NotificationTypeBidAccepted,
			"Bid accepted", "Your bid was accepted",
			data, posterID, jobUUID, "job", models.PriorityHigh)

	case jobEventBidRejected:
		bidderID, err := uuid.Parse(payload.BidderID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		notifType := models.NotificationTypeBidRejected
		title, body := "Bid declined", "Your bid was not selected"
		if payload.QuotaRefunded {
			notifType = models.NotificationTypeQuotaRefunded
			title, body = "Bid declined", "Your bid was not selected. Your daily bid quota has been refunded."
		}
		data["action_state"] = "denied"
		data["available_actions"] = ""
		
		// Update the poster's original NEW_BID notification to reflect the denied state
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, &bidderID, &jobUUID, map[string]string{
			"action_state":      "denied",
			"available_actions": "",
		})

		data["action_id"] = "OPEN_JOB"
		data["action_deep_link"] = "vihi://job/" + payload.JobID
		return c.notifService.CreateNotification(ctx, bidderID, notifType, title, body,
			data, posterID, jobUUID, "job", models.PriorityNormal)

	case jobEventBidWithdrawn:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil {
			return nil
		}
		bidderID, _ := uuid.Parse(payload.BidderID)

		// Update the poster's original NEW_BID notification to reflect the withdrawn state
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, &bidderID, &jobUUID, map[string]string{
			"action_state":      "withdrawn",
			"available_actions": "",
		})
		return nil

	case jobEventHired:
		hiredID, err := uuid.Parse(payload.HiredUserID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		if err := c.notifService.CreateNotification(ctx, hiredID, models.NotificationTypeHired,
			"You're hired!", "You were selected for the job",
			data, posterID, jobUUID, "job", models.PriorityHigh); err != nil {
			return err
		}

		// Update the poster's original NEW_BID notification for the hired person
		_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, &hiredID, &jobUUID, map[string]string{
			"action_state":      "completed",
			"available_actions": "OPEN_CHAT",
		})

		for _, bidderIDStr := range payload.RejectedBidderIDs {
			rejID, err := uuid.Parse(bidderIDStr)
			if err != nil {
				continue
			}

			// Update the poster's original NEW_BID notifications for the rejected bidders
			_ = c.notifService.PatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, &rejID, &jobUUID, map[string]string{
				"action_state":      "denied",
				"available_actions": "",
			})

			_ = c.notifService.CreateNotification(ctx, rejID, models.NotificationTypeQuotaRefunded,
				"Job filled", "Another bidder was selected. Your bid quota has been refunded.",
				data, posterID, jobUUID, "job", models.PriorityNormal)
		}
		return nil

	case jobEventCompleted:
		posterID, err := uuid.Parse(payload.PosterID)
		if err != nil {
			return nil
		}
		workerID, _ := uuid.Parse(payload.WorkerID)
		if err := c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeJobCompleted,
			"Job completed", "The job has been marked complete",
			data, workerID, jobUUID, "job", models.PriorityNormal); err != nil {
			return err
		}
		if payload.WorkerID != "" {
			_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeJobCompleted,
				"Job completed", "The job has been marked complete",
				data, posterID, jobUUID, "job", models.PriorityNormal)
		}
		return nil

	case jobEventCancelled:
		posterID, _ := uuid.Parse(payload.PosterID)
		workerID, _ := uuid.Parse(payload.WorkerID)
		title, body := "Job cancelled", "The job was cancelled."

		if posterID != uuid.Nil {
			_ = c.notifService.BulkPatchNotificationData(ctx, posterID, models.NotificationTypeNewBid, jobUUID, map[string]string{
				"action_state":      "cancelled",
				"available_actions": "",
			})
		}

		if payload.CancelledBy == "poster" && payload.WorkerID != "" {
			_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeJobCancelled, title, body, data, posterID, jobUUID, "job", models.PriorityNormal)
		} else if payload.CancelledBy == "worker" && payload.PosterID != "" {
			_ = c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeJobCancelled, title, body, data, workerID, jobUUID, "job", models.PriorityNormal)
		} else {
			// CancelJob (before hire) or generic: notify both if present
			if payload.PosterID != "" {
				_ = c.notifService.CreateNotification(ctx, posterID, models.NotificationTypeJobCancelled, title, body, data, uuid.Nil, jobUUID, "job", models.PriorityNormal)
			}
			if payload.WorkerID != "" {
				_ = c.notifService.CreateNotification(ctx, workerID, models.NotificationTypeJobCancelled, title, body, data, uuid.Nil, jobUUID, "job", models.PriorityNormal)
			}
		}
		return nil

	case jobEventQuotaRefunded:
		bidderID, err := uuid.Parse(payload.BidderID)
		if err != nil {
			return nil
		}
		posterID, _ := uuid.Parse(payload.PosterID)
		return c.notifService.CreateNotification(ctx, bidderID, models.NotificationTypeQuotaRefunded,
			"Bid quota refunded", "Your bid quota has been refunded.",
			data, posterID, jobUUID, "job", models.PriorityNormal)

	default:
		log.Printf("[job] unknown job event type: %s", payload.Event)
		return nil
	}
}

func deriveDurableName(base, subject string) string {
	switch subject {
	case "vihi.user.events.v1":
		return base + "-user"
	case "vihi.chat.events.v1":
		return base + "-chat"
	case "vihi.job.events.v1":
		return base + "-job"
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
	case "vihi.job.events.v1", "vihi.share.events.v1":
		return "JOB_SHARE_EVENTS", nil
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
