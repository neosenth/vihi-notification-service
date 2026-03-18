package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strings"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	notificationv1 "git.xsenth.com/neosenth/vihi-gen-go/notification/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"github.com/google/uuid"
)

// NotificationHandler implements the NotificationService Connect-RPC handler
type NotificationHandler struct {
	notifService *service.NotificationService
}

// NewNotificationHandler creates a new notification handler
func NewNotificationHandler(notifService *service.NotificationService) *NotificationHandler {
	return &NotificationHandler{notifService: notifService}
}

// Ensure NotificationHandler implements the interface
var _ notificationv1connect.NotificationServiceHandler = (*NotificationHandler)(nil)

// RegisterDevice registers a device for push notifications
func (h *NotificationHandler) RegisterDevice(
	ctx context.Context,
	req *connect.Request[notificationv1.RegisterDeviceRequest],
) (*connect.Response[notificationv1.RegisterDeviceResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	device, err := h.notifService.RegisterDevice(
		ctx, userID,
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

// UnregisterDevice removes a device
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

	if err := h.notifService.UnregisterDevice(ctx, deviceID, userID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.UnregisterDeviceResponse{Success: true}), nil
}

// ListDevices returns all devices for a user
func (h *NotificationHandler) ListDevices(
	ctx context.Context,
	req *connect.Request[notificationv1.ListDevicesRequest],
) (*connect.Response[notificationv1.ListDevicesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	devices, err := h.notifService.ListDevices(ctx, userID)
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

// GetNotifications retrieves notifications
func (h *NotificationHandler) GetNotifications(
	ctx context.Context,
	req *connect.Request[notificationv1.GetNotificationsRequest],
) (*connect.Response[notificationv1.GetNotificationsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	typeFilter := ""
	if req.Msg.TypeFilter != notificationv1.NotificationType_NOTIFICATION_TYPE_UNSPECIFIED {
		typeFilter = notificationTypeToString(req.Msg.TypeFilter)
	}

	notifications, hasNext, unreadCount, err := h.notifService.GetNotifications(
		ctx, userID, page, pageSize, req.Msg.UnreadOnly, typeFilter,
	)
	if err != nil {
		log.Printf(
			"[notif-handler] GetNotifications failed user=%s page=%d page_size=%d unread_only=%t type_filter=%q: %v",
			userID, page, pageSize, req.Msg.UnreadOnly, typeFilter, err,
		)
		return nil, errutil.ToConnectError(err)
	}

	protoNotifs := make([]*notificationv1.Notification, len(notifications))
	for i, n := range notifications {
		protoNotifs[i] = modelToProtoNotification(n)
	}

	return connect.NewResponse(&notificationv1.GetNotificationsResponse{
		Notifications: protoNotifs,
		Pagination: &commonv1.PaginationResponse{
			Page:        int32(page),
			PageSize:    int32(pageSize),
			HasNext:     hasNext,
			HasPrevious: page > 1,
		},
		UnreadCount: int32(unreadCount),
	}), nil
}

// MarkAsRead marks a notification as read
func (h *NotificationHandler) MarkAsRead(
	ctx context.Context,
	req *connect.Request[notificationv1.MarkAsReadRequest],
) (*connect.Response[notificationv1.MarkAsReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	notifID, err := uuid.Parse(req.Msg.NotificationId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}

	if err := h.notifService.MarkAsRead(ctx, notifID, userID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.MarkAsReadResponse{Success: true}), nil
}

// MarkAllAsRead marks all notifications as read
func (h *NotificationHandler) MarkAllAsRead(
	ctx context.Context,
	req *connect.Request[notificationv1.MarkAllAsReadRequest],
) (*connect.Response[notificationv1.MarkAllAsReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	count, err := h.notifService.MarkAllAsRead(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.MarkAllAsReadResponse{
		Success:     true,
		MarkedCount: int32(count),
	}), nil
}

// GetUnreadCount returns unread count
func (h *NotificationHandler) GetUnreadCount(
	ctx context.Context,
	req *connect.Request[notificationv1.GetUnreadCountRequest],
) (*connect.Response[notificationv1.GetUnreadCountResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	count, err := h.notifService.GetUnreadCount(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.GetUnreadCountResponse{
		Count: int32(count),
	}), nil
}

// DeleteNotification deletes a notification
func (h *NotificationHandler) DeleteNotification(
	ctx context.Context,
	req *connect.Request[notificationv1.DeleteNotificationRequest],
) (*connect.Response[notificationv1.DeleteNotificationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	notifID, err := uuid.Parse(req.Msg.NotificationId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}

	if err := h.notifService.DeleteNotification(ctx, notifID, userID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.DeleteNotificationResponse{Success: true}), nil
}

// GetPreferences returns user preferences
func (h *NotificationHandler) GetPreferences(
	ctx context.Context,
	req *connect.Request[notificationv1.GetPreferencesRequest],
) (*connect.Response[notificationv1.GetPreferencesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	prefs, err := h.notifService.GetPreferences(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.GetPreferencesResponse{
		Preferences: preferencesToProto(prefs),
	}), nil
}

// UpdatePreferences updates user preferences
func (h *NotificationHandler) UpdatePreferences(
	ctx context.Context,
	req *connect.Request[notificationv1.UpdatePreferencesRequest],
) (*connect.Response[notificationv1.UpdatePreferencesResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	prefs := preferencesFromProto(req.Msg.Preferences)
	if err := h.notifService.UpdatePreferences(ctx, userID, prefs); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&notificationv1.UpdatePreferencesResponse{
		Preferences: preferencesToProto(prefs),
	}), nil
}

// StreamNotifications streams notifications in real-time
func (h *NotificationHandler) StreamNotifications(
	ctx context.Context,
	req *connect.Request[notificationv1.StreamNotificationsRequest],
	stream *connect.ServerStream[notificationv1.Notification],
) error {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	events, closeFn, err := h.notifService.SubscribeStreamEvents(ctx, userID)
	if err != nil {
		return errutil.ToConnectError(err)
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	// Seed stream by sending the latest unread notifications first, so clients can
	// render quickly before incremental events arrive.
	initial, _, _, err := h.notifService.GetNotifications(ctx, userID, 1, 20, false, "")
	if err == nil {
		for _, n := range initial {
			if sendErr := stream.Send(modelToProtoNotification(n)); sendErr != nil {
				return sendErr
			}
		}
	}

	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeat.C:
			// Keep stream active through intermediaries; send a lightweight synthetic ping.
			if err := stream.Send(&notificationv1.Notification{
				Id:        "",
				Type:      notificationv1.NotificationType_NOTIFICATION_TYPE_UNSPECIFIED,
				Title:     "",
				Body:      "",
				Data:      map[string]string{"event_type": "heartbeat"},
				Priority:  notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_LOW,
				IsRead:    true,
				CreatedAt: time.Now().Unix(),
			}); err != nil {
				return err
			}
		case evt, ok := <-events:
			if !ok {
				return nil
			}
			if evt.NotificationID == "" {
				// Send state transition hints even when no single notification payload exists.
				if err := stream.Send(&notificationv1.Notification{
					Id:        "",
					Type:      notificationv1.NotificationType_NOTIFICATION_TYPE_UNSPECIFIED,
					Title:     "",
					Body:      "",
					Data:      map[string]string{"event_type": evt.EventType},
					Priority:  notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_LOW,
					IsRead:    true,
					CreatedAt: evt.OccurredAt,
				}); err != nil {
					return err
				}
				continue
			}
			notifID, parseErr := uuid.Parse(evt.NotificationID)
			if parseErr != nil {
				log.Printf("[notif-stream] invalid notification id %q: %v", evt.NotificationID, parseErr)
				continue
			}
			notif, getErr := h.notifService.GetNotificationByID(ctx, userID, notifID)
			if getErr != nil {
				log.Printf("[notif-stream] fetch notification id=%s: %v", notifID, getErr)
				continue
			}
			if notif == nil {
				// Deleted notification event.
				if err := stream.Send(&notificationv1.Notification{
					Id:        evt.NotificationID,
					Type:      notificationv1.NotificationType_NOTIFICATION_TYPE_UNSPECIFIED,
					Title:     "",
					Body:      "",
					Data:      map[string]string{"event_type": evt.EventType},
					Priority:  notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_LOW,
					IsRead:    true,
					CreatedAt: evt.OccurredAt,
				}); err != nil {
					return err
				}
				continue
			}
			if err := stream.Send(modelToProtoNotification(*notif)); err != nil {
				return err
			}
		}
	}
}

func modelToProtoNotification(n models.Notification) *notificationv1.Notification {
	data := make(map[string]string)
	if len(n.Data) > 0 {
		_ = json.Unmarshal(n.Data, &data)
	}
	protoNotif := &notificationv1.Notification{
		Id:             n.ID.String(),
		Type:           notificationTypeToProto(n.Type),
		Title:          n.Title,
		Body:           n.Body.String,
		Data:           data,
		Priority:       priorityToProto(n.Priority),
		IsRead:         n.IsRead,
		CreatedAt:      n.CreatedAt.Unix(),
		ActionId:       data["action_id"],
		ActionDeepLink: data["action_deep_link"],
		CategoryId:     data["category_id"],
	}
	if n.ActorID.Valid {
		protoNotif.Actor = &notificationv1.Actor{
			UserId: n.ActorID.UUID.String(),
		}
		if username := firstNonEmpty(
			data["actor_display_name"],
			data["actor_username"],
			data["sender_display_name"],
			data["sender_username"],
		); username != "" {
			protoNotif.Actor.Username = username
		}
		if avatarURL := firstNonEmpty(data["actor_avatar_url"], data["sender_avatar_url"]); avatarURL != "" {
			protoNotif.Actor.AvatarUrl = avatarURL
		}
	}
	if n.TargetType.Valid && n.TargetID.Valid {
		protoNotif.Target = &notificationv1.Target{
			Type: n.TargetType.String,
			Id:   n.TargetID.UUID.String(),
		}
	}
	return protoNotif
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// Helper functions

func extractPagination(p *commonv1.PaginationRequest) (int, int) {
	if p == nil {
		return 1, 20
	}
	page := int(p.Page)
	pageSize := int(p.PageSize)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 50 {
		pageSize = 50
	}
	return page, pageSize
}

func createPaginationResponse(page, pageSize int, total int64) *commonv1.PaginationResponse {
	totalPages := int32(1)
	if pageSize > 0 && total > 0 {
		totalPages = int32((total + int64(pageSize) - 1) / int64(pageSize))
	}
	return &commonv1.PaginationResponse{
		Page:        int32(page),
		PageSize:    int32(pageSize),
		TotalPages:  totalPages,
		TotalItems:  total,
		HasNext:     int32(page) < totalPages,
		HasPrevious: page > 1,
	}
}

func deviceTypeToString(dt notificationv1.DeviceType) string {
	switch dt {
	case notificationv1.DeviceType_DEVICE_TYPE_IOS:
		return models.DeviceTypeIOS
	case notificationv1.DeviceType_DEVICE_TYPE_ANDROID:
		return models.DeviceTypeAndroid
	case notificationv1.DeviceType_DEVICE_TYPE_WEB:
		return models.DeviceTypeWeb
	default:
		return models.DeviceTypeAndroid
	}
}

func deviceTypeToProto(dt string) notificationv1.DeviceType {
	switch dt {
	case models.DeviceTypeIOS:
		return notificationv1.DeviceType_DEVICE_TYPE_IOS
	case models.DeviceTypeAndroid:
		return notificationv1.DeviceType_DEVICE_TYPE_ANDROID
	case models.DeviceTypeWeb:
		return notificationv1.DeviceType_DEVICE_TYPE_WEB
	default:
		return notificationv1.DeviceType_DEVICE_TYPE_UNSPECIFIED
	}
}

func notificationTypeToString(nt notificationv1.NotificationType) string {
	switch nt {
	case notificationv1.NotificationType_NOTIFICATION_TYPE_LIKE:
		return models.NotificationTypeLike
	case notificationv1.NotificationType_NOTIFICATION_TYPE_COMMENT:
		return models.NotificationTypeComment
	case notificationv1.NotificationType_NOTIFICATION_TYPE_FOLLOW:
		return models.NotificationTypeFollow
	case notificationv1.NotificationType_NOTIFICATION_TYPE_MENTION:
		return models.NotificationTypeMention
	case notificationv1.NotificationType_NOTIFICATION_TYPE_REPLY:
		return models.NotificationTypeReply
	case notificationv1.NotificationType_NOTIFICATION_TYPE_VIDEO_READY:
		return models.NotificationTypeVideoReady
	case notificationv1.NotificationType_NOTIFICATION_TYPE_MILESTONE:
		return models.NotificationTypeMilestone
	case notificationv1.NotificationType_NOTIFICATION_TYPE_TRENDING:
		return models.NotificationTypeTrending
	case notificationv1.NotificationType_NOTIFICATION_TYPE_MESSAGE:
		return models.NotificationTypeMessage
	case notificationv1.NotificationType_NOTIFICATION_TYPE_NEW_BID:
		return models.NotificationTypeNewBid
	case notificationv1.NotificationType_NOTIFICATION_TYPE_BID_ACCEPTED:
		return models.NotificationTypeBidAccepted
	case notificationv1.NotificationType_NOTIFICATION_TYPE_BID_REJECTED:
		return models.NotificationTypeBidRejected
	case notificationv1.NotificationType_NOTIFICATION_TYPE_HIRED:
		return models.NotificationTypeHired
	case notificationv1.NotificationType_NOTIFICATION_TYPE_JOB_COMPLETED:
		return models.NotificationTypeJobCompleted
	case notificationv1.NotificationType_NOTIFICATION_TYPE_JOB_CANCELLED:
		return models.NotificationTypeJobCancelled
	case notificationv1.NotificationType_NOTIFICATION_TYPE_SMART_MESSAGE:
		return models.NotificationTypeSmartMessage
	case notificationv1.NotificationType_NOTIFICATION_TYPE_QUOTA_REFUNDED:
		return models.NotificationTypeQuotaRefunded
	default:
		return ""
	}
}

func notificationTypeToProto(nt string) notificationv1.NotificationType {
	switch nt {
	case models.NotificationTypeLike:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_LIKE
	case models.NotificationTypeComment:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_COMMENT
	case models.NotificationTypeFollow:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_FOLLOW
	case models.NotificationTypeMention:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_MENTION
	case models.NotificationTypeReply:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_REPLY
	case models.NotificationTypeVideoReady:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_VIDEO_READY
	case models.NotificationTypeMilestone:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_MILESTONE
	case models.NotificationTypeTrending:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_TRENDING
	case models.NotificationTypeMessage:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_MESSAGE
	case models.NotificationTypeNewBid:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_NEW_BID
	case models.NotificationTypeBidAccepted:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_BID_ACCEPTED
	case models.NotificationTypeBidRejected:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_BID_REJECTED
	case models.NotificationTypeHired:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_HIRED
	case models.NotificationTypeJobCompleted:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_JOB_COMPLETED
	case models.NotificationTypeJobCancelled:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_JOB_CANCELLED
	case models.NotificationTypeSmartMessage:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_SMART_MESSAGE
	case models.NotificationTypeQuotaRefunded:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_QUOTA_REFUNDED
	default:
		return notificationv1.NotificationType_NOTIFICATION_TYPE_UNSPECIFIED
	}
}

func priorityToProto(p string) notificationv1.NotificationPriority {
	switch p {
	case models.PriorityLow:
		return notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_LOW
	case models.PriorityNormal:
		return notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_NORMAL
	case models.PriorityHigh:
		return notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_HIGH
	default:
		return notificationv1.NotificationPriority_NOTIFICATION_PRIORITY_NORMAL
	}
}

func preferencesToProto(p *models.NotificationPreferences) *notificationv1.NotificationPreferences {
	prefs := &notificationv1.NotificationPreferences{
		Likes:        p.Likes,
		Comments:     p.Comments,
		Follows:      p.Follows,
		Mentions:     p.Mentions,
		Replies:      p.Replies,
		Messages:     p.Messages,
		VideoUpdates: p.VideoUpdates,
		Marketing:    p.Marketing,
		Locale:       p.Locale,
	}
	if p.QuietHoursStart.Valid {
		prefs.QuietHoursStart = p.QuietHoursStart.String
	}
	if p.QuietHoursEnd.Valid {
		prefs.QuietHoursEnd = p.QuietHoursEnd.String
	}
	return prefs
}

func preferencesFromProto(p *notificationv1.NotificationPreferences) *models.NotificationPreferences {
	prefs := &models.NotificationPreferences{
		Likes:        p.Likes,
		Comments:     p.Comments,
		Follows:      p.Follows,
		Mentions:     p.Mentions,
		Replies:      p.Replies,
		Messages:     p.Messages,
		VideoUpdates: p.VideoUpdates,
		Marketing:    p.Marketing,
		Locale:       p.Locale,
	}
	if p.QuietHoursStart != "" {
		prefs.QuietHoursStart = models.NullString{NullString: sql.NullString{String: p.QuietHoursStart, Valid: true}}
	}
	if p.QuietHoursEnd != "" {
		prefs.QuietHoursEnd = models.NullString{NullString: sql.NullString{String: p.QuietHoursEnd, Valid: true}}
	}
	return prefs
}
