package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strings"
	"time"

	"connectrpc.com/connect"
	notificationv1 "git.xsenth.com/neosenth/vihi-gen-go/notification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	deliveryservice "git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"github.com/google/uuid"
)

type NotificationHandler struct {
	deliveryService *deliveryservice.NotificationService
}

func NewNotificationHandler(deliveryService *deliveryservice.NotificationService) *NotificationHandler {
	return &NotificationHandler{deliveryService: deliveryService}
}

var _ notificationv1connect.NotificationServiceHandler = (*NotificationHandler)(nil)

func (h *NotificationHandler) RegisterDevice(
	ctx context.Context,
	req *connect.Request[notificationv1.RegisterDeviceRequest],
) (*connect.Response[notificationv1.RegisterDeviceResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	device, err := h.deliveryService.RegisterDevice(
		ctx,
		userID,
		req.Msg.FcmToken,
		deviceTypeToString(req.Msg.DeviceType),
		req.Msg.DeviceName,
		req.Msg.AppVersion,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.RegisterDeviceResponse{
		DeviceId: device.ID.String(),
		Success:  true,
	}), nil
}

func (h *NotificationHandler) UnregisterDevice(
	ctx context.Context,
	req *connect.Request[notificationv1.UnregisterDeviceRequest],
) (*connect.Response[notificationv1.UnregisterDeviceResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	deviceID, err := uuid.Parse(req.Msg.DeviceId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}

	if err := h.deliveryService.UnregisterDevice(ctx, deviceID, userID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.UnregisterDeviceResponse{Success: true}), nil
}

func (h *NotificationHandler) ListDevices(
	ctx context.Context,
	req *connect.Request[notificationv1.ListDevicesRequest],
) (*connect.Response[notificationv1.ListDevicesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	devices, err := h.deliveryService.ListDevices(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	protoDevices := make([]*notificationv1.Device, len(devices))
	for i, d := range devices {
		protoDevices[i] = &notificationv1.Device{
			Id:           d.ID.String(),
			DeviceName:   d.DeviceName.String,
			DeviceType:   deviceTypeToProto(d.DeviceType),
			AppVersion:   d.AppVersion.String,
			LastActiveAt: d.LastActiveAt.Unix(),
			CreatedAt:    d.CreatedAt.Unix(),
		}
	}

	return connect.NewResponse(&notificationv1.ListDevicesResponse{
		Devices: protoDevices,
	}), nil
}

func (h *NotificationHandler) GetPreferences(
	ctx context.Context,
	req *connect.Request[notificationv1.GetPreferencesRequest],
) (*connect.Response[notificationv1.GetPreferencesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	prefs, err := h.deliveryService.GetPreferences(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.GetPreferencesResponse{
		Preferences: preferencesToProto(prefs),
	}), nil
}

func (h *NotificationHandler) UpdatePreferences(
	ctx context.Context,
	req *connect.Request[notificationv1.UpdatePreferencesRequest],
) (*connect.Response[notificationv1.UpdatePreferencesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	prefs := preferencesFromProto(req.Msg.Preferences)
	if err := h.deliveryService.UpdatePreferences(ctx, userID, prefs); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.UpdatePreferencesResponse{
		Preferences: preferencesToProto(prefs),
	}), nil
}

func (h *NotificationHandler) ListNotifications(
	ctx context.Context,
	req *connect.Request[notificationv1.ListNotificationsRequest],
) (*connect.Response[notificationv1.ListNotificationsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	typeFilter := kindFilterToNotificationType(req.Msg.KindFilter)

	itemsData, nextCursor, unreadCount, err := h.deliveryService.ListNotifications(
		ctx,
		userID,
		int(req.Msg.PageSize),
		req.Msg.Cursor,
		req.Msg.UnreadOnly,
		typeFilter,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	items := make([]*notificationv1.NotificationThread, 0, len(itemsData))
	for _, item := range itemsData {
		items = append(items, notificationToProto(item))
	}

	return connect.NewResponse(&notificationv1.ListNotificationsResponse{
		Notifications: items,
		NextCursor:    nextCursor,
		UnreadCount:   int32(unreadCount),
	}), nil
}

func (h *NotificationHandler) StreamNotifications(
	ctx context.Context,
	req *connect.Request[notificationv1.StreamNotificationsRequest],
	stream *connect.ServerStream[notificationv1.StreamNotificationsResponse],
) error {
	const keepaliveInterval = 25 * time.Second

	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	log.Printf("[notifications-stream] subscribe user=%s", userID)
	defer log.Printf("[notifications-stream] unsubscribe user=%s", userID)

	events, closeFn, err := h.deliveryService.SubscribeStreamEvents(ctx, userID)
	if err != nil {
		return errutil.ToConnectError(err)
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	initial, _, initialUnreadCount, err := h.deliveryService.ListNotifications(ctx, userID, 20, "", false, "")
	currentUnreadCount := int32(initialUnreadCount)
	if err != nil {
		if unreadCount, unreadErr := h.deliveryService.GetUnreadCount(ctx, userID); unreadErr == nil {
			currentUnreadCount = int32(unreadCount)
		}
	}

	lastSentAt := time.Now()
	send := func(event *notificationv1.NotificationStreamEvent) error {
		if event == nil {
			return nil
		}
		if err := stream.Send(&notificationv1.StreamNotificationsResponse{
			Event:       event,
			UnreadCount: currentUnreadCount,
		}); err != nil {
			return err
		}
		lastSentAt = time.Now()
		return nil
	}
	refreshUnreadCount := func() {
		unreadCount, unreadErr := h.deliveryService.GetUnreadCount(ctx, userID)
		if unreadErr != nil {
			return
		}
		currentUnreadCount = int32(unreadCount)
	}

	if err := send(notificationKeepaliveEvent(time.Now())); err != nil {
		return err
	}
	for _, item := range initial {
		if err := send(&notificationv1.NotificationStreamEvent{
			EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_UPSERT_THREAD,
			Payload: &notificationv1.NotificationStreamEvent_Thread{
				Thread: notificationToProto(item),
			},
		}); err != nil {
			return err
		}
	}

	keepaliveTicker := time.NewTicker(keepaliveInterval)
	defer keepaliveTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-keepaliveTicker.C:
			if time.Since(lastSentAt) < keepaliveInterval {
				continue
			}
			if err := send(notificationKeepaliveEvent(time.Now())); err != nil {
				return err
			}
		case evt, ok := <-events:
			if !ok {
				return nil
			}
			switch evt.EventType {
			case "mark_all_read":
				currentUnreadCount = 0
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_MARK_ALL_READ,
					Payload: &notificationv1.NotificationStreamEvent_MarkAllRead{
						MarkAllRead: &notificationv1.MarkAllNotificationsReadEvent{},
					},
				}); err != nil {
					return err
				}
			case "deleted":
				refreshUnreadCount()
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_DELETE_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_DeleteThread{
						DeleteThread: &notificationv1.DeleteNotificationThreadEvent{
							NotificationId: evt.NotificationID,
						},
					},
				}); err != nil {
					return err
				}
			default:
				notificationID, err := uuid.Parse(evt.NotificationID)
				if err != nil {
					continue
				}
				item, err := h.deliveryService.GetNotificationByID(ctx, userID, notificationID)
				if err != nil || item == nil {
					continue
				}
				refreshUnreadCount()
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_UPSERT_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_Thread{
						Thread: notificationToProto(*item),
					},
				}); err != nil {
					return err
				}
			}
		}
	}
}

func notificationKeepaliveEvent(now time.Time) *notificationv1.NotificationStreamEvent {
	return &notificationv1.NotificationStreamEvent{
		EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_KEEPALIVE,
		Payload: &notificationv1.NotificationStreamEvent_Keepalive{
			Keepalive: &notificationv1.NotificationKeepaliveEvent{
				ServerTimeMs: now.UnixMilli(),
			},
		},
	}
}

func (h *NotificationHandler) MarkNotificationRead(
	ctx context.Context,
	req *connect.Request[notificationv1.MarkNotificationReadRequest],
) (*connect.Response[notificationv1.MarkNotificationReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	notificationID, err := uuid.Parse(req.Msg.NotificationId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if err := h.deliveryService.MarkAsRead(ctx, notificationID, userID); err != nil {
		return nil, errutil.ToConnectError(err)
	}
	item, err := h.deliveryService.GetNotificationByID(ctx, userID, notificationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &notificationv1.MarkNotificationReadResponse{Success: item != nil}
	if item != nil {
		resp.Notification = notificationToProto(*item)
	}
	return connect.NewResponse(resp), nil
}

func (h *NotificationHandler) MarkAllNotificationsRead(
	ctx context.Context,
	req *connect.Request[notificationv1.MarkAllNotificationsReadRequest],
) (*connect.Response[notificationv1.MarkAllNotificationsReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	count, err := h.deliveryService.MarkAllAsRead(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&notificationv1.MarkAllNotificationsReadResponse{
		Success:     true,
		MarkedCount: int32(count),
	}), nil
}

func (h *NotificationHandler) GetUnreadNotificationCount(
	ctx context.Context,
	req *connect.Request[notificationv1.GetUnreadNotificationCountRequest],
) (*connect.Response[notificationv1.GetUnreadNotificationCountResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	count, err := h.deliveryService.GetUnreadCount(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&notificationv1.GetUnreadNotificationCountResponse{Count: int32(count)}), nil
}

func notificationToProto(item basemodels.Notification) *notificationv1.NotificationThread {
	metadata := notificationMetadata(item.Data)
	out := &notificationv1.NotificationThread{
		Id:            item.ID.String(),
		SourceEventId: item.SourceEventID,
		Kind:          typeToProtoKind(item.Type),
		State:         metadataStateToProto(item.Type, metadata),
		Title:         item.Title,
		Body:          item.Body.String,
		Metadata:      metadata,
		IsRead:        item.IsRead,
		CreatedAt:     item.CreatedAt.Unix(),
		UpdatedAt:     item.CreatedAt.Unix(),
	}
	if actor := actorToProto(item, metadata); actor != nil {
		out.Actor = actor
	}
	if target := targetToProto(item, metadata); target != nil {
		out.Target = target
	}
	if conversationID := firstNonEmpty(metadata["conversation_id"]); conversationID != "" {
		out.ConversationId = &conversationID
	}
	if gigID := firstNonEmpty(metadata["gig_id"], targetIDForProto(item, metadata, "gig")); gigID != "" {
		out.GigId = &gigID
	}
	if quoteID := firstNonEmpty(metadata["quote_id"], targetIDForProto(item, metadata, "quote")); quoteID != "" {
		out.QuoteId = &quoteID
	}
	if contentID := firstNonEmpty(metadata["content_id"], metadata["video_id"], targetIDForProto(item, metadata, "video")); contentID != "" {
		out.ContentId = &contentID
	}
	return out
}

func notificationMetadata(raw json.RawMessage) map[string]string {
	if len(raw) == 0 {
		return map[string]string{}
	}
	meta := map[string]string{}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return map[string]string{}
	}
	return meta
}

func actorToProto(item basemodels.Notification, metadata map[string]string) *notificationv1.NotificationActor {
	userID := ""
	if item.ActorID.Valid {
		userID = item.ActorID.UUID.String()
	}
	username := firstNonEmpty(metadata["actor_username"])
	displayName := firstNonEmpty(metadata["actor_display_name"], username)
	avatarURL := firstNonEmpty(metadata["actor_avatar_url"])
	if userID == "" && username == "" && displayName == "" && avatarURL == "" {
		return nil
	}
	return &notificationv1.NotificationActor{
		UserId:      userID,
		Username:    username,
		DisplayName: displayName,
		AvatarUrl:   avatarURL,
	}
}

func targetToProto(item basemodels.Notification, metadata map[string]string) *notificationv1.NotificationTarget {
	targetType := strings.TrimSpace(item.TargetType.String)
	targetID := targetIDForProto(item, metadata, targetType)
	parentID := firstNonEmpty(metadata["target_parent_id"], metadata["parent_comment_id"])
	if targetType == "" && targetID == "" && parentID == "" {
		return nil
	}
	return &notificationv1.NotificationTarget{
		Type:     targetTypeToProto(targetType),
		Id:       targetID,
		ParentId: parentID,
	}
}

func targetIDForProto(item basemodels.Notification, metadata map[string]string, targetType string) string {
	if item.TargetID.Valid {
		return item.TargetID.UUID.String()
	}
	switch strings.TrimSpace(targetType) {
	case "user":
		return firstNonEmpty(metadata["actor_user_id"], metadata["follower_id"])
	case "video":
		return firstNonEmpty(metadata["content_id"], metadata["video_id"])
	case "comment":
		return firstNonEmpty(metadata["comment_id"])
	case "gig":
		return firstNonEmpty(metadata["gig_id"])
	case "quote":
		return firstNonEmpty(metadata["quote_id"])
	case "conversation", "message":
		return firstNonEmpty(metadata["conversation_id"])
	default:
		return firstNonEmpty(
			metadata["target_id"],
			metadata["content_id"],
			metadata["gig_id"],
			metadata["quote_id"],
			metadata["conversation_id"],
		)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func kindFilterToNotificationType(kind *notificationv1.NotificationKind) string {
	if kind == nil {
		return ""
	}
	switch *kind {
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_LIKE:
		return basemodels.NotificationTypeLike
	case notificationv1.NotificationKind_NOTIFICATION_KIND_FOLLOW_RECEIVED:
		return basemodels.NotificationTypeFollow
	default:
		return ""
	}
}

func typeToProtoKind(notificationType string) notificationv1.NotificationKind {
	switch strings.TrimSpace(notificationType) {
	case basemodels.NotificationTypeLike:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_LIKE
	case basemodels.NotificationTypeComment:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_COMMENT
	case basemodels.NotificationTypeMention:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MENTION
	case basemodels.NotificationTypeReply:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_REPLY
	case basemodels.NotificationTypeMilestone:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MILESTONE
	case basemodels.NotificationTypeTrending:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_TRENDING
	case basemodels.NotificationTypeFollow:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_FOLLOW_RECEIVED
	case basemodels.NotificationTypeNewQuote:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_RECEIVED
	case basemodels.NotificationTypeQuoteAccepted, basemodels.NotificationTypeQuoteRejected:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_OUTCOME
	case basemodels.NotificationTypeQuotaRefunded:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTA_REFUNDED
	case basemodels.NotificationTypeVideoReady:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_VIDEO_WORKFLOW
	case basemodels.NotificationTypeNewGigPosting,
		basemodels.NotificationTypeSmartMessage,
		basemodels.NotificationTypeHired,
		basemodels.NotificationTypeGigCompleted,
		basemodels.NotificationTypeGigCancelled,
		basemodels.NotificationTypeNewsletter,
		basemodels.NotificationTypeMarketing:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SYSTEM
	default:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_UNSPECIFIED
	}
}

func metadataStateToProto(notificationType string, metadata map[string]string) notificationv1.NotificationState {
	switch strings.TrimSpace(notificationType) {
	case basemodels.NotificationTypeVideoReady:
		return notificationv1.NotificationState_NOTIFICATION_STATE_COMPLETED
	default:
		return notificationv1.NotificationState_NOTIFICATION_STATE_INFO
	}
}

func deviceTypeToString(dt notificationv1.DeviceType) string {
	switch dt {
	case notificationv1.DeviceType_DEVICE_TYPE_IOS:
		return basemodels.DeviceTypeIOS
	case notificationv1.DeviceType_DEVICE_TYPE_ANDROID:
		return basemodels.DeviceTypeAndroid
	case notificationv1.DeviceType_DEVICE_TYPE_WEB:
		return basemodels.DeviceTypeWeb
	default:
		return basemodels.DeviceTypeAndroid
	}
}

func deviceTypeToProto(dt string) notificationv1.DeviceType {
	switch dt {
	case basemodels.DeviceTypeIOS:
		return notificationv1.DeviceType_DEVICE_TYPE_IOS
	case basemodels.DeviceTypeAndroid:
		return notificationv1.DeviceType_DEVICE_TYPE_ANDROID
	case basemodels.DeviceTypeWeb:
		return notificationv1.DeviceType_DEVICE_TYPE_WEB
	default:
		return notificationv1.DeviceType_DEVICE_TYPE_UNSPECIFIED
	}
}

func targetTypeToProto(targetType string) notificationv1.NotificationTargetType {
	switch strings.TrimSpace(targetType) {
	case "user":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_USER
	case "video":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_VIDEO
	case "comment":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_COMMENT
	case "gig":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_GIG
	case "quote":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_QUOTE
	case "conversation", "message":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_CONVERSATION
	case "order":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_ORDER
	case "rating":
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_RATING
	default:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_SYSTEM
	}
}

func preferencesToProto(p *basemodels.NotificationPreferences) *notificationv1.NotificationPreferences {
	prefs := &notificationv1.NotificationPreferences{
		Likes:              p.Likes,
		Comments:           p.Comments,
		Follows:            p.Follows,
		Mentions:           p.Mentions,
		Replies:            p.Replies,
		Messages:           p.Messages,
		VideoUpdates:       p.VideoUpdates,
		Marketing:          p.Marketing,
		Locale:             p.Locale,
		PauseAll:           p.PauseAll,
		NewGigPostings:     p.NewGigPostings,
		QuoteStatusUpdates: p.QuoteStatusUpdates,
		Newsletter:         p.Newsletter,
	}
	if p.QuietHoursStart.Valid {
		prefs.QuietHoursStart = p.QuietHoursStart.String
	}
	if p.QuietHoursEnd.Valid {
		prefs.QuietHoursEnd = p.QuietHoursEnd.String
	}
	return prefs
}

func preferencesFromProto(p *notificationv1.NotificationPreferences) *basemodels.NotificationPreferences {
	prefs := &basemodels.NotificationPreferences{
		Likes:              p.Likes,
		Comments:           p.Comments,
		Follows:            p.Follows,
		Mentions:           p.Mentions,
		Replies:            p.Replies,
		Messages:           p.Messages,
		VideoUpdates:       p.VideoUpdates,
		Marketing:          p.Marketing,
		Locale:             p.Locale,
		PauseAll:           p.PauseAll,
		NewGigPostings:     p.NewGigPostings,
		QuoteStatusUpdates: p.QuoteStatusUpdates,
		Newsletter:         p.Newsletter,
	}
	if p.QuietHoursStart != "" {
		prefs.QuietHoursStart = basemodels.NullString{NullString: sql.NullString{String: p.QuietHoursStart, Valid: true}}
	}
	if p.QuietHoursEnd != "" {
		prefs.QuietHoursEnd = basemodels.NullString{NullString: sql.NullString{String: p.QuietHoursEnd, Valid: true}}
	}
	return prefs
}
