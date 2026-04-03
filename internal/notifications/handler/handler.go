package handler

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

	"connectrpc.com/connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	notificationv1 "git.xsenth.com/neosenth/vihi-gen-go/notification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	deliveryservice "git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"github.com/google/uuid"
)

type notificationService interface {
	RegisterDevice(
		ctx context.Context,
		userID uuid.UUID,
		fcmToken string,
		deviceType string,
		deviceName string,
		appVersion string,
	) (*basemodels.Device, error)
	UnregisterDevice(ctx context.Context, deviceID uuid.UUID, userID uuid.UUID) error
	ListDevices(ctx context.Context, userID uuid.UUID) ([]basemodels.Device, error)
	GetPreferences(ctx context.Context, userID uuid.UUID) (*basemodels.NotificationPreferences, error)
	UpdatePreferences(ctx context.Context, userID uuid.UUID, prefs *basemodels.NotificationPreferences) error
	ListNotifications(
		ctx context.Context,
		userID uuid.UUID,
		pageSize int,
		cursor string,
		unreadOnly bool,
		typeFilter string,
	) ([]basemodels.NotificationFeedItem, string, int, error)
	SubscribeStreamEvents(
		ctx context.Context,
		userID uuid.UUID,
	) (<-chan deliveryservice.StreamEvent, func() error, error)
	GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error)
	GetNotificationByID(ctx context.Context, userID uuid.UUID, notificationID uuid.UUID) (*basemodels.NotificationFeedItem, error)
	MarkAsRead(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error
	MarkAllAsRead(ctx context.Context, userID uuid.UUID) (int64, error)
}

type NotificationHandler struct {
	deliveryService notificationService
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

func (h *NotificationHandler) NotificationStream(
	ctx context.Context,
	stream *connect.BidiStream[notificationv1.NotificationStreamCommand, notificationv1.StreamNotificationsResponse],
) error {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	streamSessionID := strings.TrimSpace(middleware.GetStreamSessionID(ctx))
	start := time.Now()
	var streamErr error

	log.Printf(
		"[notifications-stream] subscribe user=%s stream_session=%s",
		userID,
		streamSessionID,
	)
	defer func() {
		log.Printf(
			"[notifications-stream] close user=%s stream_session=%s duration=%s reason=%s",
			userID,
			streamSessionID,
			time.Since(start).Round(time.Millisecond),
			notificationStreamCloseReason(streamErr, ctx.Err()),
		)
	}()

	events, closeFn, err := h.deliveryService.SubscribeStreamEvents(ctx, userID)
	if err != nil {
		return errutil.ToConnectError(err)
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	currentUnreadCount := int32(0)
	if unreadCount, unreadErr := h.deliveryService.GetUnreadCount(ctx, userID); unreadErr == nil {
		currentUnreadCount = int32(unreadCount)
	}

	type outboundMessage struct {
		response   *notificationv1.StreamNotificationsResponse
		kind       string
		eventType  string
		clientTime int64
	}

	outbound := make(chan outboundMessage, 64)
	sendErrCh := make(chan error, 1)
	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		firstFrameSent := false
		for msg := range outbound {
			if msg.response == nil {
				continue
			}
			if !firstFrameSent {
				firstFrameSent = true
				log.Printf(
					"[notifications-stream] first outbound frame user=%s stream_session=%s kind=%s event_type=%s unread_count=%d",
					userID,
					streamSessionID,
					msg.kind,
					msg.eventType,
					msg.response.GetUnreadCount(),
				)
			}
			if err := stream.Send(msg.response); err != nil {
				log.Printf(
					"[notifications-stream] send failure user=%s stream_session=%s kind=%s event_type=%s err=%v",
					userID,
					streamSessionID,
					msg.kind,
					msg.eventType,
					err,
				)
				select {
				case sendErrCh <- err:
				default:
				}
				return
			}
			switch msg.kind {
			case "pong":
				log.Printf(
					"[notifications-stream] pong sent user=%s stream_session=%s event_type=%s client_time_ms=%d unread_count=%d",
					userID,
					streamSessionID,
					msg.eventType,
					msg.clientTime,
					msg.response.GetUnreadCount(),
				)
			default:
				log.Printf(
					"[notifications-stream] event sent user=%s stream_session=%s event_type=%s unread_count=%d",
					userID,
					streamSessionID,
					msg.eventType,
					msg.response.GetUnreadCount(),
				)
			}
		}
	}()
	defer func() {
		close(outbound)
		<-senderDone
	}()

	enqueue := func(
		event *notificationv1.NotificationStreamEvent,
		kind string,
		clientTime int64,
	) error {
		if event == nil {
			return nil
		}
		msg := outboundMessage{
			response: &notificationv1.StreamNotificationsResponse{
				Event:       event,
				UnreadCount: currentUnreadCount,
			},
			kind:       kind,
			eventType:  notificationStreamEventLabel(event),
			clientTime: clientTime,
		}
		select {
		case outbound <- msg:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
	refreshUnreadCount := func() {
		unreadCount, unreadErr := h.deliveryService.GetUnreadCount(ctx, userID)
		if unreadErr != nil {
			return
		}
		currentUnreadCount = int32(unreadCount)
	}

	pingCh := make(chan int64, 16)
	recvErrCh := make(chan error, 1)
	go func() {
		for {
			command, err := stream.Receive()
			if err != nil {
				log.Printf(
					"[notifications-stream] receive loop exiting user=%s stream_session=%s reason=%s err=%v",
					userID,
					streamSessionID,
					notificationStreamCloseReason(err, ctx.Err()),
					err,
				)
				select {
				case recvErrCh <- err:
				default:
				}
				return
			}
			switch payload := command.Command.(type) {
			case *notificationv1.NotificationStreamCommand_Ping:
				clientTimeMs := payload.Ping.GetClientTimeMs()
				select {
				case pingCh <- clientTimeMs:
				case <-ctx.Done():
					return
				}
			default:
				continue
			}
		}
	}()

	select {
	case outbound <- outboundMessage{
		response: &notificationv1.StreamNotificationsResponse{
			UnreadCount: currentUnreadCount,
		},
		kind:      "sync",
		eventType: "initial_sync",
	}:
	case <-ctx.Done():
		streamErr = ctx.Err()
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			streamErr = ctx.Err()
			return nil
		case err := <-sendErrCh:
			streamErr = err
			return err
		case err := <-recvErrCh:
			streamErr = err
			return err
		case clientTimeMs := <-pingCh:
			if err := enqueue(notificationPongEvent(time.Now(), clientTimeMs), "pong", clientTimeMs); err != nil {
				streamErr = err
				return err
			}
		case evt, ok := <-events:
			if !ok {
				return nil
			}
			switch evt.EventType {
			case "mark_all_read":
				currentUnreadCount = 0
				if err := enqueue(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_MARK_ALL_READ,
					Payload: &notificationv1.NotificationStreamEvent_MarkAllRead{
						MarkAllRead: &notificationv1.MarkAllNotificationsReadEvent{},
					},
				}, "event", 0); err != nil {
					streamErr = err
					return err
				}
			case "deleted":
				refreshUnreadCount()
				if err := enqueue(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_DELETE_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_DeleteThread{
						DeleteThread: &notificationv1.DeleteNotificationThreadEvent{
							NotificationId: evt.NotificationID,
						},
					},
				}, "event", 0); err != nil {
					streamErr = err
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
				if !basemodels.IsVisibleAlertFeedType(item.Type) {
					refreshUnreadCount()
					continue
				}
				refreshUnreadCount()
				if err := enqueue(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_UPSERT_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_Thread{
						Thread: notificationToProto(*item),
					},
				}, "event", 0); err != nil {
					streamErr = err
					return err
				}
			}
		}
	}
}

func notificationPongEvent(now time.Time, clientTimeMs int64) *notificationv1.NotificationStreamEvent {
	pong := &notificationv1.Pong{
		ServerTimeMs: now.UnixMilli(),
	}
	if clientTimeMs != 0 {
		echo := clientTimeMs
		pong.ClientTimeMs = &echo
	}
	return &notificationv1.NotificationStreamEvent{
		EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_KEEPALIVE,
		Payload: &notificationv1.NotificationStreamEvent_Pong{
			Pong: pong,
		},
	}
}

func notificationStreamEventLabel(event *notificationv1.NotificationStreamEvent) string {
	if event == nil {
		return "unknown"
	}
	switch event.Payload.(type) {
	case *notificationv1.NotificationStreamEvent_Pong:
		return "pong"
	case *notificationv1.NotificationStreamEvent_Thread:
		return "upsert_thread"
	case *notificationv1.NotificationStreamEvent_DeleteThread:
		return "delete_thread"
	case *notificationv1.NotificationStreamEvent_MarkAllRead:
		return "mark_all_read"
	default:
		return event.GetEventType().String()
	}
}

func notificationStreamCloseReason(streamErr, ctxErr error) string {
	switch {
	case errors.Is(streamErr, context.Canceled), errors.Is(ctxErr, context.Canceled):
		return "context_canceled"
	case errors.Is(streamErr, context.DeadlineExceeded), errors.Is(ctxErr, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case streamErr != nil:
		return "stream_error"
	default:
		return "completed"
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

func notificationToProto(item basemodels.NotificationFeedItem) *notificationv1.NotificationThread {
	metadata := notificationMetadata(item.Metadata)
	actorPreviews := actorPreviewsToProto(item.PreviewActors)
	presentation := notificationPresentationToProto(item, actorPreviews)
	out := &notificationv1.NotificationThread{
		Id:               item.ID.String(),
		Kind:             typeToProtoKind(item.Type),
		State:            metadataStateToProto(item.Type, metadata),
		IsRead:           item.IsRead,
		CreatedAt:        item.CreatedAt.Unix(),
		UpdatedAt:        item.LastActivityAt.Unix(),
		Presentation:     presentation,
		Media:            mediaToProto(metadata),
		NavigationTarget: navigationTargetToProto(item, metadata, actorPreviews),
		QuoteCard:        quoteCardToProto(item, metadata),
	}
	return out
}

func mediaToProto(metadata map[string]string) *notificationv1.AlertMedia {
	thumbnailURL := firstNonEmpty(metadata["thumbnail_url"], metadata["media_url"])
	if thumbnailURL == "" {
		return nil
	}
	return &notificationv1.AlertMedia{ThumbnailUrl: thumbnailURL}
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

func notificationPresentationToProto(
	item basemodels.NotificationFeedItem,
	actorPreviews []*notificationv1.NotificationActor,
) *notificationv1.NotificationPresentation {
	presentation := &notificationv1.NotificationPresentation{
		Headline:             strings.TrimSpace(item.Headline),
		MessageKey:           strings.TrimSpace(item.MessageKey),
		ActorPreviews:        actorPreviews,
		AdditionalActorCount: int32(max(item.DistinctActorCount-len(actorPreviews), 0)),
		GroupedCount:         int32(item.GroupedCount),
		LastActivityAt:       item.LastActivityAt.Unix(),
	}
	if item.Snippet.Valid {
		snippet := strings.TrimSpace(item.Snippet.String)
		if snippet != "" {
			presentation.Snippet = &snippet
		}
	}
	return presentation
}

func actorPreviewsToProto(raw json.RawMessage) []*notificationv1.NotificationActor {
	if len(raw) == 0 {
		return nil
	}
	var previews []basemodels.NotificationActorPreview
	if err := json.Unmarshal(raw, &previews); err != nil {
		return nil
	}
	out := make([]*notificationv1.NotificationActor, 0, len(previews))
	for _, preview := range previews {
		userID := strings.TrimSpace(preview.UserID)
		username := strings.TrimSpace(preview.Username)
		displayName := firstNonEmpty(
			notificationDisplayName(preview.DisplayName),
			username,
		)
		avatarURL := strings.TrimSpace(preview.AvatarURL)
		if userID == "" && username == "" && displayName == "" && avatarURL == "" {
			continue
		}
		out = append(out, &notificationv1.NotificationActor{
			UserId:      userID,
			Username:    username,
			DisplayName: displayName,
			AvatarUrl:   avatarURL,
		})
	}
	return out
}

func navigationTargetToProto(
	item basemodels.NotificationFeedItem,
	metadata map[string]string,
	actorPreviews []*notificationv1.NotificationActor,
) *notificationv1.AlertNavigationTarget {
	userID := firstNonEmpty(
		primaryActorUserID(actorPreviews),
		metadata["actor_user_id"],
		metadata["sender_id"],
		metadata["follower_id"],
	)
	contentID := firstNonEmpty(
		metadata["content_id"],
		metadata["video_id"],
		targetIDForProto(item, metadata, "video"),
	)
	conversationID := firstNonEmpty(
		metadata["conversation_id"],
		targetIDForProto(item, metadata, "conversation"),
	)
	gigID := firstNonEmpty(metadata["gig_id"], targetIDForProto(item, metadata, "gig"))
	quoteID := firstNonEmpty(metadata["quote_id"], targetIDForProto(item, metadata, "quote"))
	parentID := firstNonEmpty(metadata["target_parent_id"], metadata["parent_comment_id"])

	target := &notificationv1.AlertNavigationTarget{
		UserId:         userID,
		ContentId:      contentID,
		ConversationId: conversationID,
		GigId:          gigID,
		QuoteId:        quoteID,
		ParentId:       parentID,
	}
	switch strings.TrimSpace(item.Type) {
	case basemodels.NotificationTypeFollow:
		if userID == "" {
			return nil
		}
		target.RouteType = notificationv1.AlertRouteTargetType_ALERT_ROUTE_TARGET_TYPE_PROFILE
	case basemodels.NotificationTypeLike,
		basemodels.NotificationTypeComment,
		basemodels.NotificationTypeMention,
		basemodels.NotificationTypeReply,
		basemodels.NotificationTypeTrending:
		if contentID == "" {
			return nil
		}
		target.RouteType = notificationv1.AlertRouteTargetType_ALERT_ROUTE_TARGET_TYPE_VIDEO
	case basemodels.NotificationTypeMessage, basemodels.NotificationTypeSmartMessage:
		if conversationID == "" {
			return nil
		}
		target.RouteType = notificationv1.AlertRouteTargetType_ALERT_ROUTE_TARGET_TYPE_CHAT
	case basemodels.NotificationTypeNewQuote,
		basemodels.NotificationTypeQuoteAccepted,
		basemodels.NotificationTypeQuoteRejected,
		basemodels.NotificationTypeQuotaRefunded:
		if quoteID == "" {
			return nil
		}
		target.RouteType = notificationv1.AlertRouteTargetType_ALERT_ROUTE_TARGET_TYPE_QUOTE_DETAIL
	default:
		return nil
	}
	return target
}

func quoteCardToProto(
	item basemodels.NotificationFeedItem,
	metadata map[string]string,
) *notificationv1.AlertQuoteCard {
	switch strings.TrimSpace(item.Type) {
	case basemodels.NotificationTypeNewQuote,
		basemodels.NotificationTypeQuoteAccepted,
		basemodels.NotificationTypeQuoteRejected,
		basemodels.NotificationTypeQuotaRefunded:
	default:
		return nil
	}
	quoteID := strings.TrimSpace(metadata["quote_id"])
	gigID := strings.TrimSpace(metadata["gig_id"])
	if quoteID == "" && gigID == "" {
		return nil
	}
	card := &notificationv1.AlertQuoteCard{
		QuoteId:            quoteID,
		GigId:              gigID,
		Currency:           firstNonEmpty(metadata["currency"], "INR"),
		CanOpenQuoteDetail: quoteID != "",
	}
	if amount := strings.TrimSpace(metadata["amount"]); amount != "" {
		if parsed, err := strconv.ParseInt(amount, 10, 64); err == nil {
			card.Price = parsed
		}
	}
	if strings.TrimSpace(metadata["best_match"]) == "true" {
		card.Badges = append(card.Badges, gigv1.QuoteBadge_QUOTE_BADGE_BEST_MATCH)
	}
	if strings.TrimSpace(metadata["highly_rated"]) == "true" {
		card.Badges = append(card.Badges, gigv1.QuoteBadge_QUOTE_BADGE_HIGHLY_RATED)
	}
	return card
}

func primaryActorUserID(actorPreviews []*notificationv1.NotificationActor) string {
	if len(actorPreviews) == 0 {
		return ""
	}
	return strings.TrimSpace(actorPreviews[0].GetUserId())
}

func targetIDForProto(item basemodels.NotificationFeedItem, metadata map[string]string, targetType string) string {
	normalizedType := strings.TrimSpace(targetType)
	if item.TargetID.Valid &&
		item.TargetType.Valid &&
		strings.TrimSpace(item.TargetType.String) == normalizedType {
		return item.TargetID.UUID.String()
	}
	switch normalizedType {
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

func legacyBodyForFeedItem(
	item basemodels.NotificationFeedItem,
	metadata map[string]string,
	actorPreviews []*notificationv1.NotificationActor,
) string {
	actorOne := ""
	actorTwo := ""
	if len(actorPreviews) > 0 {
		actorOne = firstNonEmpty(
			notificationDisplayName(actorPreviews[0].DisplayName),
			actorPreviews[0].Username,
		)
	}
	if len(actorPreviews) > 1 {
		actorTwo = firstNonEmpty(
			notificationDisplayName(actorPreviews[1].DisplayName),
			actorPreviews[1].Username,
		)
	}
	additionalActors := item.DistinctActorCount - len(actorPreviews)
	if additionalActors < 0 {
		additionalActors = 0
	}
	isGrouped := item.GroupedCount > 1

	switch strings.TrimSpace(item.MessageKey) {
	case "social_like":
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "liked your video", "liked your video", isGrouped)
	case "follow_received":
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "started following you", "started following you", isGrouped)
	case "social_comment":
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "commented on your video", "commented on your video", true)
		}
		if actorOne != "" {
			return actorOne + " commented:"
		}
		return "Commented on your video"
	case "social_mention":
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "mentioned you in comments", "mentioned you in comments", true)
		}
		if actorOne != "" {
			return actorOne + " mentioned you:"
		}
		return "Mentioned you in comments"
	case "social_reply":
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "replied to your comment", "replied to your comment", true)
		}
		if actorOne != "" {
			return actorOne + " replied to your comment."
		}
		return "Replied to your comment."
	case "quote_received":
		if actorOne != "" {
			return actorOne + " sent a quote."
		}
		return "Someone sent a quote."
	case "quote_outcome":
		if strings.TrimSpace(metadata["quote_status"]) == "accepted" {
			return "Your quote was accepted."
		}
		return firstNonEmpty(metadata["quote_outcome_body"], "Your quote was not selected.")
	case "quote_quota_refunded":
		return "Your quote quota has been refunded."
	case "video_ready":
		return "Your video is ready to watch."
	case "milestone":
		if value := strings.TrimSpace(metadata["milestone_value"]); value != "" {
			return "You reached " + value + " followers."
		}
		return "You reached a new milestone."
	case "social_trending":
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "shared your video", "shared your video", isGrouped)
	default:
		return firstNonEmpty(strings.TrimSpace(metadata["message_preview"]), strings.TrimSpace(metadata["body_fallback"]))
	}
}

func renderGroupedSentence(
	actorOne string,
	actorTwo string,
	additionalActors int,
	singularTail string,
	groupedTail string,
	isGrouped bool,
) string {
	if !isGrouped {
		if actorOne != "" {
			return actorOne + " " + singularTail
		}
		return titleCase(singularTail)
	}
	switch {
	case actorOne != "" && actorTwo != "" && additionalActors > 0:
		return actorOne + ", " + actorTwo + " and " + fmt.Sprintf("%d", additionalActors) + " others " + groupedTail
	case actorOne != "" && actorTwo != "":
		return actorOne + " and " + actorTwo + " " + groupedTail
	case actorOne != "" && additionalActors > 0:
		return actorOne + " and " + fmt.Sprintf("%d", additionalActors) + " others " + groupedTail
	case actorOne != "":
		return actorOne + " " + groupedTail
	default:
		return titleCase(groupedTail)
	}
}

func titleCase(value string) string {
	if value == "" {
		return ""
	}
	return strings.ToUpper(value[:1]) + value[1:]
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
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

func kindFilterToNotificationType(kind *notificationv1.NotificationKind) string {
	if kind == nil {
		return ""
	}
	switch *kind {
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_LIKE:
		return basemodels.NotificationTypeLike
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_COMMENT,
		notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MENTION,
		notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_REPLY:
		return basemodels.NotificationFeedFilterComments
	case notificationv1.NotificationKind_NOTIFICATION_KIND_FOLLOW_RECEIVED:
		return basemodels.NotificationTypeFollow
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_RECEIVED,
		notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_OUTCOME,
		notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTA_REFUNDED:
		return basemodels.NotificationFeedFilterQuotes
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
