package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strings"
	"time"

	"connectrpc.com/connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	notificationv1 "git.xsenth.com/neosenth/vihi-gen-go/notification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	feedservice "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/service"
	notificationstream "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/stream"
	deliveryservice "git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"github.com/google/uuid"
)

type NotificationHandler struct {
	deliveryService *deliveryservice.NotificationService
	feedService     *feedservice.FeedService
	gigHydrator     workflowNotificationHydrator
}

type workflowNotificationHydrator interface {
	BatchGetWorkflowNotificationViews(
		ctx context.Context,
		refs []*gigv1.WorkflowNotificationRef,
	) ([]*gigv1.WorkflowNotificationView, error)
}

func NewNotificationHandler(
	deliveryService *deliveryservice.NotificationService,
	feedService *feedservice.FeedService,
	gigHydrator workflowNotificationHydrator,
) *NotificationHandler {
	return &NotificationHandler{
		deliveryService: deliveryService,
		feedService:     feedService,
		gigHydrator:     gigHydrator,
	}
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

	kindFilter := ""
	if req.Msg.KindFilter != nil {
		kindFilter = kindToString(*req.Msg.KindFilter)
	}
	threads, nextCursor, unreadCount, err := h.feedService.ListNotifications(
		ctx,
		userID,
		int(req.Msg.PageSize),
		req.Msg.Cursor,
		req.Msg.UnreadOnly,
		kindFilter,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	threads = h.hydrateThreadsForResponse(ctx, userID, threads)
	items := make([]*notificationv1.NotificationThread, 0, len(threads))
	for _, thread := range threads {
		items = append(items, threadToProto(thread))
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
	events, closeFn, err := h.feedService.SubscribeStreamEvents(ctx, userID)
	if err != nil {
		return errutil.ToConnectError(err)
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	initial, _, initialUnreadCount, err := h.feedService.ListNotifications(ctx, userID, 20, "", false, "")
	currentUnreadCount := int32(initialUnreadCount)
	if err != nil {
		if unreadCount, unreadErr := h.feedService.GetUnreadCount(ctx, userID); unreadErr == nil {
			currentUnreadCount = int32(unreadCount)
		}
	}
	initial = h.hydrateThreadsForResponse(ctx, userID, initial)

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
		unreadCount, unreadErr := h.feedService.GetUnreadCount(ctx, userID)
		if unreadErr != nil {
			return
		}
		currentUnreadCount = int32(unreadCount)
	}

	if err := send(notificationKeepaliveEvent(time.Now())); err != nil {
		return err
	}

	if err == nil {
		for _, thread := range initial {
			if err := send(&notificationv1.NotificationStreamEvent{
				EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_UPSERT_THREAD,
				Payload: &notificationv1.NotificationStreamEvent_Thread{
					Thread: threadToProto(thread),
				},
			}); err != nil {
				return err
			}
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
			case notificationstream.EventTypeMarkAllRead:
				currentUnreadCount = 0
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_MARK_ALL_READ,
					Payload: &notificationv1.NotificationStreamEvent_MarkAllRead{
						MarkAllRead: &notificationv1.MarkAllNotificationsReadEvent{ThreadVersion: evt.ThreadVersion},
					},
				}); err != nil {
					return err
				}
			case notificationstream.EventTypeDeleteThread:
				refreshUnreadCount()
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_DELETE_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_DeleteThread{
						DeleteThread: &notificationv1.DeleteNotificationThreadEvent{
							NotificationId: evt.NotificationID,
							AggregateKey:   evt.AggregateKey,
							ThreadVersion:  evt.ThreadVersion,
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
				thread, err := h.feedService.GetThreadByID(ctx, userID, notificationID)
				if err != nil || thread == nil {
					continue
				}
				hydrated := h.hydrateThreadForResponse(ctx, userID, *thread)
				refreshUnreadCount()
				if err := send(&notificationv1.NotificationStreamEvent{
					EventType: notificationv1.NotificationStreamEventType_NOTIFICATION_STREAM_EVENT_TYPE_UPSERT_THREAD,
					Payload: &notificationv1.NotificationStreamEvent_Thread{
						Thread: threadToProto(hydrated),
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
	thread, err := h.feedService.MarkNotificationRead(ctx, userID, notificationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &notificationv1.MarkNotificationReadResponse{Success: thread != nil}
	if thread != nil {
		hydrated := h.hydrateThreadForResponse(ctx, userID, *thread)
		resp.Notification = threadToProto(hydrated)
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
	count, version, err := h.feedService.MarkAllNotificationsRead(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&notificationv1.MarkAllNotificationsReadResponse{
		Success:       true,
		MarkedCount:   int32(count),
		ThreadVersion: version,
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
	count, err := h.feedService.GetUnreadCount(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&notificationv1.GetUnreadNotificationCountResponse{Count: int32(count)}), nil
}

func (h *NotificationHandler) hydrateThreadsForResponse(
	ctx context.Context,
	userID uuid.UUID,
	threads []notificationsrepo.NotificationThread,
) []notificationsrepo.NotificationThread {
	if len(threads) == 0 || h.gigHydrator == nil {
		return threads
	}

	type indexedRef struct {
		index int
		ref   *gigv1.WorkflowNotificationRef
	}

	indexedRefs := make([]indexedRef, 0, len(threads))
	unique := make(map[string]*gigv1.WorkflowNotificationRef)
	for i, thread := range threads {
		ref := workflowNotificationRef(userID, thread)
		if ref == nil {
			continue
		}
		indexedRefs = append(indexedRefs, indexedRef{index: i, ref: ref})
		unique[workflowNotificationRefKey(ref)] = ref
	}
	if len(indexedRefs) == 0 {
		return threads
	}

	refs := make([]*gigv1.WorkflowNotificationRef, 0, len(unique))
	for _, ref := range unique {
		refs = append(refs, ref)
	}

	views, err := h.gigHydrator.BatchGetWorkflowNotificationViews(ctx, refs)
	if err != nil {
		log.Printf("[notifications] workflow hydration failed user=%s refs=%d: %v", userID, len(refs), err)
		for _, item := range indexedRefs {
			threads[item.index] = clearWorkflowActions(threads[item.index])
		}
		return threads
	}

	viewMap := make(map[string]*gigv1.WorkflowNotificationView, len(views))
	for _, view := range views {
		if view == nil || view.Ref == nil {
			continue
		}
		viewMap[workflowNotificationRefKey(view.Ref)] = view
	}

	for _, item := range indexedRefs {
		view := viewMap[workflowNotificationRefKey(item.ref)]
		if view == nil {
			threads[item.index] = clearWorkflowActions(threads[item.index])
			continue
		}
		threads[item.index] = applyWorkflowView(threads[item.index], view)
	}
	return threads
}

func (h *NotificationHandler) hydrateThreadForResponse(
	ctx context.Context,
	userID uuid.UUID,
	thread notificationsrepo.NotificationThread,
) notificationsrepo.NotificationThread {
	hydrated := h.hydrateThreadsForResponse(ctx, userID, []notificationsrepo.NotificationThread{thread})
	if len(hydrated) == 0 {
		return thread
	}
	return hydrated[0]
}

func workflowNotificationRef(
	viewerID uuid.UUID,
	thread notificationsrepo.NotificationThread,
) *gigv1.WorkflowNotificationRef {
	meta := decodeThreadMetadata(thread.Metadata)
	workflowID := strings.TrimSpace(meta["workflow_instance_id"])
	quoteID := strings.TrimSpace(meta["quote_id"])
	if quoteID == "" && thread.QuoteID.Valid {
		quoteID = thread.QuoteID.UUID.String()
	}
	gigID := strings.TrimSpace(meta["gig_id"])
	if gigID == "" && thread.GigID.Valid {
		gigID = thread.GigID.UUID.String()
	}

	if workflowID == "" && quoteID == "" && gigID == "" {
		return nil
	}
	if workflowID == "" && !isWorkflowBackedKind(thread.Kind) {
		return nil
	}

	return &gigv1.WorkflowNotificationRef{
		WorkflowInstanceId: workflowID,
		ViewerId:           viewerID.String(),
		QuoteId:            quoteID,
		GigId:              gigID,
	}
}

func workflowNotificationRefKey(ref *gigv1.WorkflowNotificationRef) string {
	if ref == nil {
		return ""
	}
	return strings.Join([]string{
		strings.TrimSpace(ref.GetViewerId()),
		strings.TrimSpace(ref.GetWorkflowInstanceId()),
		strings.TrimSpace(ref.GetQuoteId()),
		strings.TrimSpace(ref.GetGigId()),
	}, "|")
}

func isWorkflowBackedKind(kind string) bool {
	switch strings.TrimSpace(kind) {
	case notificationprojector.KindGigQuoteReceived,
		notificationprojector.KindGigQuoteOutcome,
		notificationprojector.KindGigHired,
		notificationprojector.KindGigCompleted,
		notificationprojector.KindGigCancelled,
		notificationprojector.KindGigRating,
		notificationprojector.KindGigHappyCode,
		notificationprojector.KindSmartGig:
		return true
	default:
		return false
	}
}

func decodeThreadMetadata(raw json.RawMessage) map[string]string {
	if len(raw) == 0 {
		return map[string]string{}
	}
	out := map[string]string{}
	_ = json.Unmarshal(raw, &out)
	return out
}

func encodeThreadMetadata(meta map[string]string) json.RawMessage {
	if len(meta) == 0 {
		return json.RawMessage(`{}`)
	}
	payload, err := json.Marshal(meta)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return payload
}

func clearWorkflowActions(thread notificationsrepo.NotificationThread) notificationsrepo.NotificationThread {
	thread.PrimaryActionType = basemodels.NullString{}
	thread.PrimaryActionLabel = basemodels.NullString{}
	thread.PrimaryActionStyle = basemodels.NullString{}
	thread.PrimaryActionDeepLink = basemodels.NullString{}
	thread.PrimaryActionEnabled = false
	thread.SecondaryActionType = basemodels.NullString{}
	thread.SecondaryActionLabel = basemodels.NullString{}
	thread.SecondaryActionStyle = basemodels.NullString{}
	thread.SecondaryActionDeepLink = basemodels.NullString{}
	thread.SecondaryActionEnabled = false
	return thread
}

func applyWorkflowView(
	thread notificationsrepo.NotificationThread,
	view *gigv1.WorkflowNotificationView,
) notificationsrepo.NotificationThread {
	if view == nil {
		return clearWorkflowActions(thread)
	}

	thread = clearWorkflowActions(thread)
	if state := strings.TrimSpace(view.GetState()); state != "" {
		thread.State = state
	}
	if title := strings.TrimSpace(view.GetTitle()); title != "" {
		thread.Title = title
	}
	if body := strings.TrimSpace(view.GetBody()); body != "" {
		thread.Body = body
	}
	ref := view.GetRef()
	if conversationID, err := uuid.Parse(strings.TrimSpace(view.GetConversationId())); err == nil && conversationID != uuid.Nil {
		thread.ConversationID = basemodels.NullUUID{UUID: conversationID, Valid: true}
	}
	if ref != nil {
		if gigID, err := uuid.Parse(strings.TrimSpace(ref.GetGigId())); err == nil && gigID != uuid.Nil {
			thread.GigID = basemodels.NullUUID{UUID: gigID, Valid: true}
		}
		if quoteID, err := uuid.Parse(strings.TrimSpace(ref.GetQuoteId())); err == nil && quoteID != uuid.Nil {
			thread.QuoteID = basemodels.NullUUID{UUID: quoteID, Valid: true}
		}
	}

	metadata := decodeThreadMetadata(thread.Metadata)
	if ref != nil {
		if workflowID := strings.TrimSpace(ref.GetWorkflowInstanceId()); workflowID != "" {
			metadata["workflow_instance_id"] = workflowID
		}
		if quoteID := strings.TrimSpace(ref.GetQuoteId()); quoteID != "" {
			metadata["quote_id"] = quoteID
		}
		if gigID := strings.TrimSpace(ref.GetGigId()); gigID != "" {
			metadata["gig_id"] = gigID
		}
	}
	if conversationID := strings.TrimSpace(view.GetConversationId()); conversationID != "" {
		metadata["conversation_id"] = conversationID
	}
	if gigTitle := strings.TrimSpace(view.GetGigTitle()); gigTitle != "" {
		metadata["gig_title"] = gigTitle
	}
	if contentID := strings.TrimSpace(view.GetContentId()); contentID != "" {
		metadata["content_id"] = contentID
	}
	thread.Metadata = encodeThreadMetadata(metadata)

	if len(view.GetActions()) > 0 {
		applyWorkflowNotificationAction(&thread, view.GetActions()[0], true)
	}
	if len(view.GetActions()) > 1 {
		applyWorkflowNotificationAction(&thread, view.GetActions()[1], false)
	}
	return thread
}

func applyWorkflowNotificationAction(
	thread *notificationsrepo.NotificationThread,
	action *gigv1.WorkflowNotificationAction,
	primary bool,
) {
	if thread == nil || action == nil {
		return
	}
	actionType := workflowNotificationActionType(strings.TrimSpace(action.GetKey()))
	if actionType == "" {
		return
	}
	record := notificationsrepo.NotificationActionRecord{
		Type:     actionType,
		Label:    strings.TrimSpace(action.GetLabel()),
		Style:    strings.TrimSpace(action.GetStyle()),
		DeepLink: strings.TrimSpace(action.GetDeepLink()),
		Enabled:  action.GetEnabled(),
	}
	if record.Style == "" {
		record.Style = notificationprojector.ActionStylePrimary
	}
	if record.Label == "" {
		record.Label = workflowNotificationActionLabel(record.Type)
	}
	if primary {
		thread.PrimaryActionType = nullableActionString(record.Type)
		thread.PrimaryActionLabel = nullableActionString(record.Label)
		thread.PrimaryActionStyle = nullableActionString(record.Style)
		thread.PrimaryActionDeepLink = nullableActionString(record.DeepLink)
		thread.PrimaryActionEnabled = record.Enabled
		return
	}
	thread.SecondaryActionType = nullableActionString(record.Type)
	thread.SecondaryActionLabel = nullableActionString(record.Label)
	thread.SecondaryActionStyle = nullableActionString(record.Style)
	thread.SecondaryActionDeepLink = nullableActionString(record.DeepLink)
	thread.SecondaryActionEnabled = record.Enabled
}

func nullableActionString(value string) basemodels.NullString {
	value = strings.TrimSpace(value)
	if value == "" {
		return basemodels.NullString{}
	}
	return basemodels.NullString{
		NullString: sql.NullString{String: value, Valid: true},
	}
}

func workflowNotificationActionType(key string) string {
	switch strings.TrimSpace(key) {
	case "ACCEPT_QUOTE":
		return notificationprojector.ActionAcceptQuote
	case "REJECT_QUOTE":
		return notificationprojector.ActionRejectQuote
	case "OPEN_CHAT":
		return notificationprojector.ActionOpenChat
	case "OPEN_GIG":
		return notificationprojector.ActionOpenGig
	case "OPEN_RATING":
		return notificationprojector.ActionOpenRating
	case "OPEN_HAPPY_CODE":
		return notificationprojector.ActionOpenHappyCode
	default:
		return ""
	}
}

func workflowNotificationActionLabel(actionType string) string {
	switch actionType {
	case notificationprojector.ActionAcceptQuote:
		return "Accept"
	case notificationprojector.ActionRejectQuote:
		return "Reject"
	case notificationprojector.ActionOpenChat:
		return "Open Chat"
	case notificationprojector.ActionOpenGig:
		return "View Gig"
	case notificationprojector.ActionOpenRating:
		return "Rate Now"
	case notificationprojector.ActionOpenHappyCode:
		return "View Code"
	default:
		return "Open"
	}
}

func threadToProto(thread notificationsrepo.NotificationThread) *notificationv1.NotificationThread {
	out := &notificationv1.NotificationThread{
		Id:           thread.ID.String(),
		AggregateKey: thread.AggregateKey,
		Kind:         kindToProto(thread.Kind),
		State:        stateToProto(thread.State),
		Title:        thread.Title,
		Body:         thread.Body,
		Target: &notificationv1.NotificationTarget{
			Type: targetTypeToProto(thread.TargetType),
			Id:   thread.TargetID,
		},
		IsRead:        thread.IsRead,
		CreatedAt:     thread.CreatedAt.Unix(),
		UpdatedAt:     thread.UpdatedAt.Unix(),
		ThreadVersion: thread.ThreadVersion,
	}
	if thread.TargetParentID.Valid {
		out.Target.ParentId = thread.TargetParentID.String
	}
	if len(thread.Metadata) > 0 {
		meta := map[string]string{}
		_ = json.Unmarshal(thread.Metadata, &meta)
		out.Metadata = meta
	}
	if thread.ActorID.Valid || thread.ActorUsername.Valid || thread.ActorDisplayName.Valid || thread.ActorAvatarURL.Valid {
		out.Actor = &notificationv1.NotificationActor{
			Username:    thread.ActorUsername.String,
			DisplayName: thread.ActorDisplayName.String,
			AvatarUrl:   thread.ActorAvatarURL.String,
		}
		if thread.ActorID.Valid {
			out.Actor.UserId = thread.ActorID.UUID.String()
		}
	}
	if action := actionToProto(
		thread.PrimaryActionType,
		thread.PrimaryActionLabel,
		thread.PrimaryActionStyle,
		thread.PrimaryActionDeepLink,
		thread.PrimaryActionEnabled,
	); action != nil {
		out.PrimaryAction = action
	}
	if action := actionToProto(
		thread.SecondaryActionType,
		thread.SecondaryActionLabel,
		thread.SecondaryActionStyle,
		thread.SecondaryActionDeepLink,
		thread.SecondaryActionEnabled,
	); action != nil {
		out.SecondaryAction = action
	}
	if thread.ConversationID.Valid {
		value := thread.ConversationID.UUID.String()
		out.ConversationId = &value
	}
	if thread.GigID.Valid {
		value := thread.GigID.UUID.String()
		out.GigId = &value
	}
	if thread.QuoteID.Valid {
		value := thread.QuoteID.UUID.String()
		out.QuoteId = &value
	}
	if thread.VideoID.Valid {
		value := thread.VideoID.UUID.String()
		out.ContentId = &value
	}
	return out
}

func actionToProto(
	actionType basemodels.NullString,
	label basemodels.NullString,
	style basemodels.NullString,
	deepLink basemodels.NullString,
	enabled bool,
) *notificationv1.NotificationAction {
	if !actionType.Valid {
		return nil
	}
	return &notificationv1.NotificationAction{
		ActionType: actionTypeToProto(actionType.String),
		Label:      label.String,
		Style:      actionStyleToProto(style.String),
		DeepLink:   deepLink.String,
		Enabled:    enabled,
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

func kindToString(kind notificationv1.NotificationKind) string {
	switch kind {
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_LIKE:
		return notificationprojector.KindSocialLike
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_COMMENT:
		return notificationprojector.KindSocialComment
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MENTION:
		return notificationprojector.KindSocialMention
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_REPLY:
		return notificationprojector.KindSocialReply
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MILESTONE:
		return notificationprojector.KindSocialMilestone
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_TRENDING:
		return notificationprojector.KindSocialTrending
	case notificationv1.NotificationKind_NOTIFICATION_KIND_FOLLOW_RECEIVED:
		return notificationprojector.KindFollowReceived
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_RECEIVED:
		return notificationprojector.KindGigQuoteReceived
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_OUTCOME:
		return notificationprojector.KindGigQuoteOutcome
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_HIRED:
		return notificationprojector.KindGigHired
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_COMPLETED:
		return notificationprojector.KindGigCompleted
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_CANCELLED:
		return notificationprojector.KindGigCancelled
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTA_REFUNDED:
		return notificationprojector.KindGigQuotaRefunded
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_RATING:
		return notificationprojector.KindGigRating
	case notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_HAPPY_CODE:
		return notificationprojector.KindGigHappyCode
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SMART_GIG:
		return notificationprojector.KindSmartGig
	case notificationv1.NotificationKind_NOTIFICATION_KIND_VIDEO_WORKFLOW:
		return notificationprojector.KindVideoWorkflow
	case notificationv1.NotificationKind_NOTIFICATION_KIND_SYSTEM:
		return notificationprojector.KindSystem
	default:
		return ""
	}
}

func kindToProto(kind string) notificationv1.NotificationKind {
	switch strings.TrimSpace(kind) {
	case notificationprojector.KindSocialLike:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_LIKE
	case notificationprojector.KindSocialComment:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_COMMENT
	case notificationprojector.KindSocialMention:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MENTION
	case notificationprojector.KindSocialReply:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_REPLY
	case notificationprojector.KindSocialMilestone:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_MILESTONE
	case notificationprojector.KindSocialTrending:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SOCIAL_TRENDING
	case notificationprojector.KindFollowReceived:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_FOLLOW_RECEIVED
	case notificationprojector.KindGigQuoteReceived:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_RECEIVED
	case notificationprojector.KindGigQuoteOutcome:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTE_OUTCOME
	case notificationprojector.KindGigHired:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_HIRED
	case notificationprojector.KindGigCompleted:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_COMPLETED
	case notificationprojector.KindGigCancelled:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_CANCELLED
	case notificationprojector.KindGigQuotaRefunded:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_QUOTA_REFUNDED
	case notificationprojector.KindGigRating:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_RATING
	case notificationprojector.KindGigHappyCode:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_GIG_HAPPY_CODE
	case notificationprojector.KindSmartGig:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SMART_GIG
	case notificationprojector.KindVideoWorkflow:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_VIDEO_WORKFLOW
	case notificationprojector.KindSystem:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_SYSTEM
	default:
		return notificationv1.NotificationKind_NOTIFICATION_KIND_UNSPECIFIED
	}
}

func stateToProto(state string) notificationv1.NotificationState {
	switch strings.TrimSpace(state) {
	case notificationprojector.StatePending:
		return notificationv1.NotificationState_NOTIFICATION_STATE_PENDING
	case notificationprojector.StateAccepted:
		return notificationv1.NotificationState_NOTIFICATION_STATE_ACCEPTED
	case "denied":
		return notificationv1.NotificationState_NOTIFICATION_STATE_REJECTED
	case notificationprojector.StateRejected:
		return notificationv1.NotificationState_NOTIFICATION_STATE_REJECTED
	case notificationprojector.StateWithdrawn:
		return notificationv1.NotificationState_NOTIFICATION_STATE_WITHDRAWN
	case notificationprojector.StateCancelled:
		return notificationv1.NotificationState_NOTIFICATION_STATE_CANCELLED
	case notificationprojector.StateHired:
		return notificationv1.NotificationState_NOTIFICATION_STATE_HIRED
	case notificationprojector.StateCompleted:
		return notificationv1.NotificationState_NOTIFICATION_STATE_COMPLETED
	case notificationprojector.StateFailed:
		return notificationv1.NotificationState_NOTIFICATION_STATE_FAILED
	case notificationprojector.StateExpired:
		return notificationv1.NotificationState_NOTIFICATION_STATE_EXPIRED
	default:
		return notificationv1.NotificationState_NOTIFICATION_STATE_INFO
	}
}

func actionTypeToProto(actionType string) notificationv1.NotificationActionType {
	switch strings.TrimSpace(actionType) {
	case notificationprojector.ActionOpenProfile:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_PROFILE
	case notificationprojector.ActionOpenGig:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_GIG
	case notificationprojector.ActionOpenVideo:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_VIDEO
	case notificationprojector.ActionOpenChat:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_CHAT
	case notificationprojector.ActionFollowBack:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_FOLLOW_BACK
	case notificationprojector.ActionAcceptQuote:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_ACCEPT_QUOTE
	case notificationprojector.ActionRejectQuote:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_REJECT_QUOTE
	case notificationprojector.ActionOpenRating:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_RATING
	case notificationprojector.ActionOpenHappyCode:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_HAPPY_CODE
	case notificationprojector.ActionOpenOrder:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_ORDER
	case notificationprojector.ActionOpenQuotes:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_OPEN_QUOTES
	default:
		return notificationv1.NotificationActionType_NOTIFICATION_ACTION_TYPE_UNSPECIFIED
	}
}

func actionStyleToProto(style string) notificationv1.NotificationActionStyle {
	switch strings.TrimSpace(style) {
	case notificationprojector.ActionStylePrimary:
		return notificationv1.NotificationActionStyle_NOTIFICATION_ACTION_STYLE_PRIMARY
	case notificationprojector.ActionStyleSecondary:
		return notificationv1.NotificationActionStyle_NOTIFICATION_ACTION_STYLE_SECONDARY
	case notificationprojector.ActionStyleDestructive:
		return notificationv1.NotificationActionStyle_NOTIFICATION_ACTION_STYLE_DESTRUCTIVE
	case notificationprojector.ActionStyleSubtle:
		return notificationv1.NotificationActionStyle_NOTIFICATION_ACTION_STYLE_SUBTLE
	default:
		return notificationv1.NotificationActionStyle_NOTIFICATION_ACTION_STYLE_UNSPECIFIED
	}
}

func targetTypeToProto(targetType string) notificationv1.NotificationTargetType {
	switch strings.TrimSpace(targetType) {
	case notificationprojector.TargetUser:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_USER
	case notificationprojector.TargetVideo:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_VIDEO
	case notificationprojector.TargetComment:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_COMMENT
	case notificationprojector.TargetGig:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_GIG
	case notificationprojector.TargetQuote:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_QUOTE
	case notificationprojector.TargetConversation:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_CONVERSATION
	case notificationprojector.TargetOrder:
		return notificationv1.NotificationTargetType_NOTIFICATION_TARGET_TYPE_ORDER
	case notificationprojector.TargetRating:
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
