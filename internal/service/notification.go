package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/fcm"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/i18n"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
)

const redisNotificationsChannelNamespace = "notifications:stream"

type StreamEvent struct {
	EventType      string `json:"event_type"`
	UserID         string `json:"user_id"`
	NotificationID string `json:"notification_id,omitempty"`
	OccurredAt     int64  `json:"occurred_at"`
}

// pushGig is a unit of work for the push worker pool
type pushGig struct {
	userID    uuid.UUID
	notifType string
	copyInput i18n.PushCopyInput
	data      map[string]string
	priority  string
}

// NotificationService handles notification business logic
type NotificationService struct {
	notifRepo  *repository.NotificationRepository
	feedRepo   *repository.NotificationFeedRepository
	deviceRepo *repository.DeviceRepository
	prefsRepo  *repository.PreferencesRepository
	fcmClient  *fcm.Client
	redis      *redis.Client
	cfg        *config.Config

	pushGigs     chan pushGig
	pushWg       sync.WaitGroup
	shutdownOnce sync.Once
	pushClosed   atomic.Bool
}

// NewNotificationService creates a new notification service and starts the push worker pool.
// Call Shutdown() before process exit to drain the queue and stop workers.
func NewNotificationService(
	notifRepo *repository.NotificationRepository,
	feedRepo *repository.NotificationFeedRepository,
	deviceRepo *repository.DeviceRepository,
	prefsRepo *repository.PreferencesRepository,
	fcmClient *fcm.Client,
	redis *redis.Client,
	cfg *config.Config,
) *NotificationService {
	n := cfg.Service.PushWorkerCount
	if n < 1 {
		n = 1
	}
	queueSize := cfg.Service.PushQueueSize
	if queueSize < 1 {
		queueSize = 256
	}
	s := &NotificationService{
		notifRepo:  notifRepo,
		feedRepo:   feedRepo,
		deviceRepo: deviceRepo,
		prefsRepo:  prefsRepo,
		fcmClient:  fcmClient,
		redis:      redis,
		cfg:        cfg,
		pushGigs:   make(chan pushGig, queueSize),
	}
	for i := 0; i < n; i++ {
		s.pushWg.Add(1)
		go s.pushWorker(i + 1)
	}
	log.Printf("[push] started %d push workers, queue size %d", n, queueSize)
	return s
}

// pushWorker runs in a loop until the push gig channel is closed
func (s *NotificationService) pushWorker(id int) {
	defer s.pushWg.Done()
	for gig := range s.pushGigs {
		s.sendPushNotification(
			context.Background(),
			gig.userID,
			gig.notifType,
			gig.copyInput,
			gig.data,
			gig.priority,
		)
	}
	log.Printf("[push] worker %d stopped", id)
}

// Shutdown closes the push gig queue and waits for all workers to finish current gigs.
// Safe to call multiple times; only the first call has effect.
// After Shutdown, enqueueing push gigs is a no-op (push is skipped).
func (s *NotificationService) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.pushClosed.Store(true)
		close(s.pushGigs)
		s.pushWg.Wait()
		log.Printf("[push] all workers stopped")
	})
}

// CreateNotification creates and sends a notification
func (s *NotificationService) CreateNotification(
	ctx context.Context,
	userID uuid.UUID,
	notifType string,
	title, body string,
	data map[string]string,
	actorID, targetID uuid.UUID,
	targetType string,
	priority string,
) error {
	if userID == uuid.Nil {
		return errutil.WrapError(errutil.ErrInvalidInput, "user_id is required")
	}
	sourceEventID := strings.TrimSpace(data["event_id"])
	if sourceEventID == "" {
		return errutil.WrapError(errutil.ErrInvalidInput, "source event id is required")
	}

	// Check user preferences
	shouldSend, err := s.prefsRepo.ShouldSendNotification(ctx, userID, notifType)
	if err != nil {
		log.Printf("[notif] preferences check failed user=%s type=%s: %v", userID, notifType, err)
		return errutil.WrapError(err, "failed to check preferences")
	}

	if !shouldSend {
		log.Printf("[notif] skipping: user %s has disabled %s notifications", userID, notifType)
		return nil // Not an error, just skip
	}
	dedupeKey := ""
	dedupeReserved := false
	if s.redis != nil {
		dedupeKey = "notifications:dedupe:" + userID.String() + ":" + notifType + ":" + sourceEventID
		ok, err := s.redis.SetNX(ctx, dedupeKey, "1", 24*time.Hour).Result()
		if err != nil {
			log.Printf("[notif] dedupe check failed user=%s type=%s event_id=%s: %v", userID, notifType, sourceEventID, err)
		} else if !ok {
			return nil
		} else {
			dedupeReserved = true
		}
	}

	data = normalizeNotificationData(data, notifType, targetType, targetID)
	persistedData := immutableNotificationData(data, actorID, targetType, targetID)

	notif := &models.Notification{
		UserID:        userID,
		SourceEventID: sourceEventID,
		Type:          notifType,
		Title:         strings.TrimSpace(title),
		Body:          models.NullString{NullString: sql.NullString{String: strings.TrimSpace(body), Valid: strings.TrimSpace(body) != ""}},
		Data:          mustMarshalNotificationData(persistedData),
		Priority:      priority,
		IsRead:        false,
	}
	if actorID != uuid.Nil {
		notif.ActorID = models.NullUUID{UUID: actorID, Valid: true}
	}
	if strings.TrimSpace(targetType) != "" {
		notif.TargetType = models.NullString{NullString: sql.NullString{String: strings.TrimSpace(targetType), Valid: true}}
	}
	if targetID != uuid.Nil {
		notif.TargetID = models.NullUUID{UUID: targetID, Valid: true}
	}
	var feedItem *models.NotificationFeedItem
	err = s.notifRepo.WithTx(ctx, func(tx *sqlx.Tx) error {
		created, createErr := s.notifRepo.CreateNotificationTx(ctx, tx, notif)
		if createErr != nil {
			return createErr
		}
		if !created {
			return nil
		}
		var upsertErr error
		feedItem, upsertErr = s.upsertFeedItemTx(ctx, tx, notif)
		return upsertErr
	})
	if err != nil {
		if dedupeReserved && s.redis != nil {
			if releaseErr := s.redis.Del(context.Background(), dedupeKey).Err(); releaseErr != nil {
				log.Printf("[notif] failed to release dedupe key user=%s type=%s source_event_id=%s: %v", userID, notifType, sourceEventID, releaseErr)
			}
		}
		log.Printf("[notif] persist failed user=%s type=%s source_event_id=%s: %v", userID, notifType, sourceEventID, err)
		return errutil.WrapError(err, "failed to persist notification")
	}
	if feedItem == nil {
		return nil
	}
	s.publishStreamEvent(ctx, StreamEvent{
		EventType:      "created",
		UserID:         userID.String(),
		NotificationID: feedItem.ID.String(),
		OccurredAt:     time.Now().Unix(),
	})

	// Send push notification if FCM is enabled (enqueue for worker pool)
	if s.fcmClient == nil {
		log.Printf("[notif] FCM client not configured; skipping push for user=%s type=%s", userID, notifType)
		return nil
	}
	if s.pushClosed.Load() {
		log.Printf("[notif] push workers shutting down; skipping push for user=%s type=%s", userID, notifType)
		return nil
	}
	// Copy data map for use in worker (map is read by goroutine after we return)
	dataCopy := make(map[string]string, len(data))
	for k, v := range data {
		dataCopy[k] = v
	}
	copyInput := pushCopyInputFromFeedItem(feedItem)
	gig := pushGig{
		userID:    userID,
		notifType: notifType,
		copyInput: copyInput,
		data:      dataCopy,
		priority:  priority,
	}
	select {
	case s.pushGigs <- gig:
		// enqueued
	default:
		// Queue full; send synchronously so we don't drop
		log.Printf("[notif] push queue full; sending synchronously user=%s type=%s", userID, notifType)
		s.sendPushNotification(
			context.Background(),
			userID,
			notifType,
			copyInput,
			dataCopy,
			priority,
		)
	}
	return nil
}

func (s *NotificationService) ShouldSendNotification(
	ctx context.Context,
	userID uuid.UUID,
	notificationType string,
) (bool, error) {
	if s.prefsRepo == nil {
		return true, nil
	}
	return s.prefsRepo.ShouldSendNotification(ctx, userID, notificationType)
}

func pushCopyInputFromFeedItem(item *models.NotificationFeedItem) i18n.PushCopyInput {
	if item == nil {
		return i18n.PushCopyInput{
			FallbackTitle: "ViHi",
		}
	}
	previewActors := parsePreviewActors(item.PreviewActors)
	actorOne := ""
	actorTwo := ""
	if len(previewActors) > 0 {
		actorOne = firstNonEmpty(
			notificationDisplayName(previewActors[0].DisplayName),
			previewActors[0].Username,
		)
	}
	if len(previewActors) > 1 {
		actorTwo = firstNonEmpty(
			notificationDisplayName(previewActors[1].DisplayName),
			previewActors[1].Username,
		)
	}
	additionalActorCount := item.DistinctActorCount - len(previewActors)
	if additionalActorCount < 0 {
		additionalActorCount = 0
	}
	fallbackTitle := strings.TrimSpace(item.Headline)
	if fallbackTitle == "" {
		fallbackTitle = "ViHi"
	}
	snippet := ""
	if item.Snippet.Valid {
		snippet = strings.TrimSpace(item.Snippet.String)
	}
	return i18n.PushCopyInput{
		FallbackTitle:        fallbackTitle,
		FallbackBody:         fallbackBodyForFeedItem(item),
		MessageKey:           strings.TrimSpace(item.MessageKey),
		Headline:             strings.TrimSpace(item.Headline),
		ActorOne:             actorOne,
		ActorTwo:             actorTwo,
		AdditionalActorCount: additionalActorCount,
		GroupedCount:         item.GroupedCount,
		Snippet:              snippet,
		Metadata:             feedMetadata(item.Metadata),
	}
}

// inQuietHours returns true if current time (UTC) falls within user's quiet hours
func inQuietHours(prefs *models.NotificationPreferences) bool {
	if !prefs.QuietHoursStart.Valid || !prefs.QuietHoursEnd.Valid {
		return false
	}
	startH, startM := parseTimeOfDay(prefs.QuietHoursStart.String)
	endH, endM := parseTimeOfDay(prefs.QuietHoursEnd.String)
	if startH < 0 || endH < 0 {
		return false
	}
	now := time.Now().UTC()
	curMin := now.Hour()*60 + now.Minute()
	startMin := startH*60 + startM
	endMin := endH*60 + endM
	if startMin <= endMin {
		return curMin >= startMin && curMin < endMin
	}
	return curMin >= startMin || curMin < endMin
}

func parseTimeOfDay(s string) (hour, min int) {
	parts := strings.Split(s, ":")
	if len(parts) < 2 {
		return -1, -1
	}
	h, _ := strconv.Atoi(strings.TrimSpace(parts[0]))
	m, _ := strconv.Atoi(strings.TrimSpace(parts[1]))
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return -1, -1
	}
	return h, m
}

// sendPushNotification sends push notification to user's devices (respects quiet hours)
func (s *NotificationService) sendPushNotification(
	ctx context.Context,
	userID uuid.UUID,
	notifType string,
	copyInput i18n.PushCopyInput,
	data map[string]string,
	priority string,
) {
	log.Printf("[push] starting send user=%s type=%s", userID, notifType)
	prefs, err := s.prefsRepo.GetPreferences(ctx, userID)
	if err != nil {
		log.Printf("[push] failed to get preferences user=%s: %v", userID, err)
		return
	}
	if prefs.PauseAll {
		log.Printf("[push] skipping: user %s paused all notifications", userID)
		return
	}
	if inQuietHours(prefs) {
		log.Printf("[push] skipping: user %s in quiet hours", userID)
		return
	}
	devices, err := s.deviceRepo.GetUserDevices(ctx, userID)
	if err != nil {
		log.Printf("[push] failed to get devices user=%s: %v", userID, err)
		return
	}
	if len(devices) == 0 {
		log.Printf("[push] no devices for user=%s type=%s (push not sent)", userID, notifType)
		return
	}
	var msg *fcm.Message
	imageURL := sanitizeNetworkURL(strings.TrimSpace(data["thumbnail_url"]))

	locTitle, locBody := i18n.TranslatePushNotification(
		prefs.Locale,
		notifType,
		copyInput,
		data,
	)

	if notifType == models.NotificationTypeMessage {
		senderID := data["userId"]
		collapseKey := "chat:" + userID.String() + ":" + senderID
		msg = fcm.BuildMessageWithCollapseKey(locTitle, locBody, data, priority, collapseKey, imageURL)
	} else {
		msg = fcm.BuildMessage(locTitle, locBody, data, priority, imageURL)
	}
	tokens := make([]string, len(devices))
	for i, d := range devices {
		tokens[i] = d.FCMToken
	}
	log.Printf("[push] sending to %d device(s) user=%s type=%s", len(tokens), userID, notifType)
	results, err := s.fcmClient.SendToMultipleDetailed(ctx, tokens, msg)
	if err != nil {
		log.Printf("[push] SendToMultiple failed user=%s: %v", userID, err)
	}
	var disabledCount int
	for _, result := range results {
		if !result.Permanent {
			continue
		}
		if disableErr := s.deviceRepo.DisableDeviceToken(ctx, result.Token, result.ReasonCode); disableErr != nil {
			log.Printf("[push] failed to disable invalid token user=%s device_index=%d: %v", userID, result.Index+1, disableErr)
			continue
		}
		disabledCount++
	}
	if disabledCount > 0 {
		log.Printf("[push] disabled %d invalid device token(s) user=%s type=%s", disabledCount, userID, notifType)
	}
	if err != nil {
		return
	}
	log.Printf("[push] sent successfully user=%s type=%s devices=%d", userID, notifType, len(tokens))
}

// ListNotifications retrieves notifications for a user using an offset cursor.
func (s *NotificationService) ListNotifications(
	ctx context.Context,
	userID uuid.UUID,
	pageSize int,
	cursor string,
	unreadOnly bool,
	typeFilter string,
) ([]models.NotificationFeedItem, string, int, error) {
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	offset := 0
	if trimmed := strings.TrimSpace(cursor); trimmed != "" {
		parsed, err := strconv.Atoi(trimmed)
		if err != nil || parsed < 0 {
			return nil, "", 0, errutil.WrapError(errutil.ErrInvalidInput, "invalid cursor")
		}
		offset = parsed
	}

	if err := s.ensureFeedProjection(ctx, userID); err != nil {
		log.Printf("[notif] ensure feed projection failed user=%s: %v", userID, err)
		return nil, "", 0, errutil.WrapError(err, "failed to sync notification feed")
	}

	notifications, hasNext, err := s.feedRepo.GetFeedItems(ctx, userID, pageSize, offset, unreadOnly, typeFilter)
	if err != nil {
		log.Printf(
			"[notif] ListNotifications failed user=%s offset=%d page_size=%d unread_only=%t type_filter=%q: %v",
			userID, offset, pageSize, unreadOnly, typeFilter, err,
		)
		return nil, "", 0, errutil.WrapError(err, "failed to get notifications")
	}

	unreadCount, err := s.feedRepo.CountUnreadFeedItems(ctx, userID)
	if err != nil {
		log.Printf(
			"[notif] ListNotifications unread count failed user=%s offset=%d page_size=%d unread_only=%t type_filter=%q: %v",
			userID, offset, pageSize, unreadOnly, typeFilter, err,
		)
		return nil, "", 0, errutil.WrapError(err, "failed to get unread count")
	}

	nextCursor := ""
	if hasNext {
		nextCursor = strconv.Itoa(offset + len(notifications))
	}

	return notifications, nextCursor, unreadCount, nil
}

// MarkAsRead marks a notification as read
func (s *NotificationService) MarkAsRead(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	if err := s.notifRepo.WithTx(ctx, func(tx *sqlx.Tx) error {
		if _, err := s.notifRepo.MarkFeedItemMembersReadTx(ctx, tx, notificationID, userID); err != nil {
			return err
		}
		return s.feedRepo.MarkFeedItemReadTx(ctx, tx, notificationID, userID)
	}); err != nil {
		return err
	}
	s.publishStreamEvent(ctx, StreamEvent{
		EventType:      "updated",
		UserID:         userID.String(),
		NotificationID: notificationID.String(),
		OccurredAt:     time.Now().Unix(),
	})
	return nil
}

func mustMarshalNotificationData(data map[string]string) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage("{}")
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return json.RawMessage("{}")
	}
	return json.RawMessage(payload)
}

func immutableNotificationData(
	data map[string]string,
	actorID uuid.UUID,
	targetType string,
	targetID uuid.UUID,
) map[string]string {
	out := make(map[string]string, len(data)+4)
	for key, value := range data {
		out[key] = value
	}
	delete(out, "event_id")
	delete(out, "action_id")
	delete(out, "action_deep_link")
	delete(out, "interaction_state")
	delete(out, "client_actions")
	if actorID != uuid.Nil {
		out["actor_user_id"] = actorID.String()
	}
	if strings.TrimSpace(targetType) != "" {
		out["target_type"] = strings.TrimSpace(targetType)
	}
	if targetID != uuid.Nil {
		out["target_id"] = targetID.String()
	}
	if strings.TrimSpace(out["target_parent_id"]) == "" {
		if parentID := strings.TrimSpace(out["parent_comment_id"]); parentID != "" {
			out["target_parent_id"] = parentID
		}
	}
	return out
}

// MarkAllAsRead marks all notifications as read
func (s *NotificationService) MarkAllAsRead(ctx context.Context, userID uuid.UUID) (int64, error) {
	var count int64
	err := s.notifRepo.WithTx(ctx, func(tx *sqlx.Tx) error {
		_, markErr := s.notifRepo.MarkAllFeedMembersReadTx(ctx, tx, userID)
		if markErr != nil {
			return markErr
		}
		markedFeedItems, feedErr := s.feedRepo.MarkAllFeedItemsReadTx(ctx, tx, userID)
		count = markedFeedItems
		return feedErr
	})
	if err != nil {
		return 0, err
	}
	s.publishStreamEvent(ctx, StreamEvent{
		EventType:  "mark_all_read",
		UserID:     userID.String(),
		OccurredAt: time.Now().Unix(),
	})
	return count, nil
}

// GetUnreadCount returns unread count
func (s *NotificationService) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	if err := s.ensureFeedProjection(ctx, userID); err != nil {
		return 0, err
	}
	return s.feedRepo.CountUnreadFeedItems(ctx, userID)
}

// DeleteNotification deletes a notification
func (s *NotificationService) DeleteNotification(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	if err := s.notifRepo.DeleteNotification(ctx, notificationID, userID); err != nil {
		return err
	}
	s.publishStreamEvent(ctx, StreamEvent{
		EventType:      "deleted",
		UserID:         userID.String(),
		NotificationID: notificationID.String(),
		OccurredAt:     time.Now().Unix(),
	})
	return nil
}

func (s *NotificationService) GetNotificationByID(
	ctx context.Context,
	userID uuid.UUID,
	notificationID uuid.UUID,
) (*models.NotificationFeedItem, error) {
	if err := s.ensureFeedProjection(ctx, userID); err != nil {
		return nil, err
	}
	return s.feedRepo.GetFeedItemByID(ctx, userID, notificationID)
}

func (s *NotificationService) streamChannel(userID uuid.UUID) string {
	return redisNotificationsChannelNamespace + ":" + userID.String()
}

func (s *NotificationService) publishStreamEvent(ctx context.Context, evt StreamEvent) {
	if s.redis == nil || evt.UserID == "" {
		return
	}
	channel := redisNotificationsChannelNamespace + ":" + evt.UserID
	payload, err := json.Marshal(evt)
	if err != nil {
		return
	}
	if err := s.redis.Publish(ctx, channel, payload).Err(); err != nil {
		log.Printf("[notif] failed to publish stream event user=%s type=%s: %v", evt.UserID, evt.EventType, err)
	}
}

func (s *NotificationService) SubscribeStreamEvents(
	ctx context.Context,
	userID uuid.UUID,
) (<-chan StreamEvent, func() error, error) {
	out := make(chan StreamEvent, 64)
	if s.redis == nil {
		close(out)
		return out, func() error { return nil }, nil
	}
	pubsub := s.redis.Subscribe(ctx, s.streamChannel(userID))
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		close(out)
		return nil, nil, err
	}
	ch := pubsub.Channel()
	go func() {
		defer close(out)
		defer pubsub.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var evt StreamEvent
				if err := json.Unmarshal([]byte(msg.Payload), &evt); err != nil {
					continue
				}
				select {
				case out <- evt:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, pubsub.Close, nil
}

func normalizeNotificationData(
	data map[string]string,
	notifType string,
	targetType string,
	targetID uuid.UUID,
) map[string]string {
	out := make(map[string]string, len(data)+6)
	for k, v := range data {
		out[k] = v
	}
	out["type"] = notifType

	actorDisplayName := firstNonEmpty(
		out["actor_display_name"],
		out["actor_username"],
		out["sender_display_name"],
		out["sender_username"],
		out["follower_display_name"],
		out["follower_username"],
	)
	actorDisplayName = notificationDisplayName(actorDisplayName)
	if actorDisplayName != "" {
		out["actor_display_name"] = actorDisplayName
	}

	actorUsername := firstNonEmpty(
		out["actor_username"],
		out["sender_username"],
		out["follower_username"],
	)
	if actorUsername != "" {
		out["actor_username"] = actorUsername
	}

	actorAvatarURL := firstNonEmpty(
		out["actor_avatar_url"],
		out["sender_avatar_url"],
		out["follower_avatar_url"],
	)
	if actorAvatarURL = sanitizeNetworkURL(actorAvatarURL); actorAvatarURL != "" {
		out["actor_avatar_url"] = actorAvatarURL
	} else {
		delete(out, "actor_avatar_url")
	}

	thumbnailURL := firstNonEmpty(
		out["thumbnail_url"],
		out["video_thumbnail"],
		out["thumbnail"],
	)
	if thumbnailURL = sanitizeNetworkURL(thumbnailURL); thumbnailURL != "" {
		out["thumbnail_url"] = thumbnailURL
	} else {
		delete(out, "thumbnail_url")
	}

	messagePreview := firstNonEmpty(
		out["message_preview"],
		out["content"],
	)
	if messagePreview != "" {
		out["message_preview"] = messagePreview
	}

	actionID := strings.TrimSpace(out["action_id"])
	if !isAllowedActionID(actionID) {
		actionID = defaultActionID(notifType)
	}
	if actionID != "" {
		out["action_id"] = actionID
	} else {
		delete(out, "action_id")
	}

	deepLink := strings.TrimSpace(out["action_deep_link"])
	if deepLink == "" || !isValidActionDeepLink(actionID, deepLink) {
		deepLink = defaultDeepLink(notifType, targetType, targetID, out)
	}
	if deepLink != "" && isValidActionDeepLink(actionID, deepLink) {
		out["action_deep_link"] = deepLink
	} else {
		delete(out, "action_deep_link")
	}
	if strings.TrimSpace(out["conversation_id"]) == "" {
		if conversationID := conversationIDFromChatDeepLink(deepLink); conversationID != "" {
			out["conversation_id"] = conversationID
		}
	}

	interactionState := sanitizeActionState(strings.TrimSpace(out["interaction_state"]))
	if interactionState != "" {
		out["interaction_state"] = interactionState
	} else {
		delete(out, "interaction_state")
	}

	clientActions := sanitizeClientActions(out["client_actions"])
	if clientActions != "" {
		out["client_actions"] = clientActions
	} else {
		delete(out, "client_actions")
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func notificationDisplayName(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return ""
	}
	parts := strings.Fields(trimmed)
	if len(parts) == 0 {
		return ""
	}
	return parts[0]
}

func conversationIDFromChatDeepLink(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	if !strings.EqualFold(parsed.Scheme, "vihi") || !strings.EqualFold(parsed.Host, "chat") {
		return ""
	}
	conversationID := strings.Trim(strings.TrimSpace(parsed.Path), "/")
	if conversationID == "" || strings.Contains(conversationID, "/") {
		return ""
	}
	return conversationID
}

func sanitizeNetworkURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return ""
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return ""
	}
	return parsed.String()
}

func isAllowedActionID(actionID string) bool {
	return sanitizeActionMetadataID(actionID) != ""
}

func sanitizeActionMetadataID(actionID string) string {
	actionID = strings.ToUpper(strings.TrimSpace(actionID))
	switch actionID {
	case "OPEN_VIDEO",
		"OPEN_PROFILE",
		"OPEN_CHAT",
		"OPEN_GIG",
		"OPEN_QUOTE_DETAIL",
		"ACCEPT_QUOTE",
		"DENY_QUOTE",
		"REJECT_QUOTE",
		"HIRE_QUOTER",
		"HIRE",
		"OPEN_RATING_DETAIL",
		"OPEN_RATING_SHEET",
		"ACKNOWLEDGE_HIRE":
		return actionID
	default:
		return ""
	}
}

func sanitizeActionState(actionState string) string {
	switch strings.ToLower(strings.TrimSpace(actionState)) {
	case "pending", "accepted", "denied", "completed", "expired", "superseded", "info", "withdrawn", "cancelled":
		return strings.ToLower(strings.TrimSpace(actionState))
	default:
		return ""
	}
}

func sanitizeClientActions(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var decoded []map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return ""
	}
	cleaned := make([]map[string]string, 0, len(decoded))
	for _, item := range decoded {
		key := sanitizeActionMetadataID(strings.TrimSpace(fmt.Sprint(item["key"])))
		if key == "" {
			continue
		}
		label := strings.TrimSpace(fmt.Sprint(item["label"]))
		style := strings.TrimSpace(fmt.Sprint(item["style"]))
		if style == "" {
			style = "secondary"
		}
		cleaned = append(cleaned, map[string]string{
			"key":   key,
			"label": label,
			"style": style,
		})
	}
	if len(cleaned) == 0 {
		return ""
	}
	out, err := json.Marshal(cleaned)
	if err != nil {
		return ""
	}
	return string(out)
}

func isValidActionDeepLink(actionID string, rawLink string) bool {
	if actionID == "" || rawLink == "" {
		return false
	}
	parsed, err := url.Parse(rawLink)
	if err != nil {
		return false
	}
	if parsed.Scheme != "vihi" {
		return false
	}
	resource := strings.TrimSpace(parsed.Host)
	if resource == "" {
		return false
	}
	idPath := strings.Trim(strings.TrimSpace(parsed.Path), "/")
	if idPath == "" {
		return false
	}

	switch actionID {
	case "OPEN_VIDEO":
		return resource == "video"
	case "OPEN_PROFILE":
		return resource == "profile"
	case "OPEN_GIG":
		return resource == "gig"
	case "OPEN_QUOTE_DETAIL":
		return resource == "quote"
	case "OPEN_CHAT":
		return resource == "chat"
	case "OPEN_IDENTITY_VERIFICATION":
		return resource == "settings" && idPath == "identity-verification"
	default:
		return false
	}
}

func defaultActionID(notifType string) string {
	switch notifType {
	case models.NotificationTypeLike, models.NotificationTypeComment, models.NotificationTypeMention, models.NotificationTypeReply, models.NotificationTypeTrending:
		return "OPEN_VIDEO"
	case models.NotificationTypeFollow:
		return "OPEN_PROFILE"
	case models.NotificationTypeMessage, models.NotificationTypeSmartMessage:
		return "OPEN_CHAT"
	case models.NotificationTypeNewQuote, models.NotificationTypeQuoteAccepted, models.NotificationTypeQuoteRejected, models.NotificationTypeHired, models.NotificationTypeGigCompleted, models.NotificationTypeGigCancelled, models.NotificationTypeQuotaRefunded:
		return "OPEN_QUOTE_DETAIL"
	case models.NotificationTypeSelfieVerification, models.NotificationTypeGovernmentIDVerification:
		return "OPEN_IDENTITY_VERIFICATION"
	default:
		return ""
	}
}

func defaultDeepLink(
	notifType string,
	targetType string,
	targetID uuid.UUID,
	data map[string]string,
) string {
	switch notifType {
	case models.NotificationTypeLike, models.NotificationTypeComment, models.NotificationTypeMention, models.NotificationTypeReply, models.NotificationTypeTrending:
		if videoID := strings.TrimSpace(data["video_id"]); videoID != "" {
			return "vihi://video/" + videoID
		}
	case models.NotificationTypeFollow:
		if actorID := strings.TrimSpace(data["actor_id"]); actorID != "" {
			return "vihi://profile/" + actorID
		}
	case models.NotificationTypeMessage, models.NotificationTypeSmartMessage:
		if conversationID := strings.TrimSpace(data["conversation_id"]); conversationID != "" {
			return "vihi://chat/" + conversationID
		}
	case models.NotificationTypeNewQuote, models.NotificationTypeQuoteAccepted, models.NotificationTypeQuoteRejected, models.NotificationTypeHired, models.NotificationTypeGigCompleted, models.NotificationTypeGigCancelled, models.NotificationTypeQuotaRefunded:
		if quoteID := strings.TrimSpace(data["quote_id"]); quoteID != "" {
			return "vihi://quote/" + quoteID
		}
		if gigID := strings.TrimSpace(data["gig_id"]); gigID != "" {
			return "vihi://gig/" + gigID
		}
	case models.NotificationTypeSelfieVerification, models.NotificationTypeGovernmentIDVerification:
		return "vihi://settings/identity-verification"
	}
	if targetType == "video" && targetID != uuid.Nil {
		return "vihi://video/" + targetID.String()
	}
	if targetType == "gig" && targetID != uuid.Nil {
		return "vihi://gig/" + targetID.String()
	}
	return ""
}

// RegisterDevice registers a device for push notifications
func (s *NotificationService) RegisterDevice(
	ctx context.Context,
	userID uuid.UUID,
	fcmToken, deviceType, deviceName, appVersion string,
) (*models.Device, error) {
	device := &models.Device{
		UserID:     userID,
		FCMToken:   fcmToken,
		DeviceType: deviceType,
		DeviceName: models.NullString{NullString: sql.NullString{String: deviceName, Valid: deviceName != ""}},
		AppVersion: models.NullString{NullString: sql.NullString{String: appVersion, Valid: appVersion != ""}},
	}

	if err := s.deviceRepo.RegisterDevice(ctx, device); err != nil {
		return nil, errutil.WrapError(err, "failed to register device")
	}

	return device, nil
}

// UnregisterDevice removes a device
func (s *NotificationService) UnregisterDevice(ctx context.Context, deviceID uuid.UUID, userID uuid.UUID) error {
	return s.deviceRepo.UnregisterDevice(ctx, deviceID, userID)
}

// ListDevices returns all devices for a user
func (s *NotificationService) ListDevices(ctx context.Context, userID uuid.UUID) ([]models.Device, error) {
	return s.deviceRepo.GetUserDevices(ctx, userID)
}

// GetPreferences returns user preferences
func (s *NotificationService) GetPreferences(ctx context.Context, userID uuid.UUID) (*models.NotificationPreferences, error) {
	return s.prefsRepo.GetPreferences(ctx, userID)
}

// UpdatePreferences updates user preferences
func (s *NotificationService) UpdatePreferences(
	ctx context.Context,
	userID uuid.UUID,
	prefs *models.NotificationPreferences,
) error {
	prefs.UserID = userID
	return s.prefsRepo.UpdatePreferences(ctx, prefs)
}
