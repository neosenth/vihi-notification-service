package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/fcm"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const presenceKeyPrefix = "presence:user:"
const presenceTTL = 5 * time.Minute

// NotificationService handles notification business logic
type NotificationService struct {
	notifRepo  *repository.NotificationRepository
	deviceRepo *repository.DeviceRepository
	prefsRepo  *repository.PreferencesRepository
	fcmClient  *fcm.Client
	redis      *redis.Client
	cfg        *config.Config
}

// NewNotificationService creates a new notification service
func NewNotificationService(
	notifRepo *repository.NotificationRepository,
	deviceRepo *repository.DeviceRepository,
	prefsRepo *repository.PreferencesRepository,
	fcmClient *fcm.Client,
	redis *redis.Client,
	cfg *config.Config,
) *NotificationService {
	return &NotificationService{
		notifRepo:  notifRepo,
		deviceRepo: deviceRepo,
		prefsRepo:  prefsRepo,
		fcmClient:  fcmClient,
		redis:      redis,
		cfg:        cfg,
	}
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
	// Check user preferences
	shouldSend, err := s.prefsRepo.ShouldSendNotification(ctx, userID, notifType)
	if err != nil {
		return errutil.WrapError(err, "failed to check preferences")
	}

	if !shouldSend {
		log.Printf("User %s has disabled %s notifications", userID, notifType)
		return nil // Not an error, just skip
	}

	// Create notification record
	dataJSON, _ := json.Marshal(data)
	notif := &models.Notification{
		UserID:   userID,
		Type:     notifType,
		Title:    title,
		Body:     models.NullString{NullString: sql.NullString{String: body, Valid: body != ""}},
		Data:     dataJSON,
		Priority: priority,
		IsRead:   false,
	}

	if actorID != uuid.Nil {
		notif.ActorID = models.NullUUID{UUID: actorID, Valid: true}
	}
	if targetID != uuid.Nil {
		notif.TargetID = models.NullUUID{UUID: targetID, Valid: true}
	}
	if targetType != "" {
		notif.TargetType = models.NullString{NullString: sql.NullString{String: targetType, Valid: true}}
	}

	// Store in database
	if err := s.notifRepo.CreateNotification(ctx, notif); err != nil {
		return errutil.WrapError(err, "failed to create notification")
	}

	// Send push notification if FCM is enabled (async; respects quiet hours and presence)
	if s.fcmClient != nil {
		go s.sendPushNotification(ctx, userID, notifType, title, body, data, priority)
	}

	return nil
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

// sendPushNotification sends push notification to user's devices (respects quiet hours and presence for chat)
func (s *NotificationService) sendPushNotification(
	ctx context.Context,
	userID uuid.UUID,
	notifType string,
	title, body string,
	data map[string]string,
	priority string,
) {
	prefs, err := s.prefsRepo.GetPreferences(ctx, userID)
	if err != nil {
		return
	}
	if inQuietHours(prefs) {
		return
	}
	if notifType == models.NotificationTypeMessage && s.redis != nil {
		key := presenceKeyPrefix + userID.String()
		if s.redis.Get(ctx, key).Err() == nil {
			return
		}
	}
	devices, err := s.deviceRepo.GetUserDevices(ctx, userID)
	if err != nil {
		log.Printf("Failed to get devices for user %s: %v", userID, err)
		return
	}
	if len(devices) == 0 {
		return
	}
	msg := fcm.BuildMessage(title, body, data, priority)
	tokens := make([]string, len(devices))
	for i, d := range devices {
		tokens[i] = d.FCMToken
	}
	if err := s.fcmClient.SendToMultiple(ctx, tokens, msg); err != nil {
		log.Printf("Failed to send push notification: %v", err)
	}
}

// GetNotifications retrieves notifications for a user
func (s *NotificationService) GetNotifications(
	ctx context.Context,
	userID uuid.UUID,
	page, pageSize int,
	unreadOnly bool,
	typeFilter string,
) ([]models.Notification, int, error) {
	offset := (page - 1) * pageSize

	notifications, err := s.notifRepo.GetNotifications(ctx, userID, pageSize, offset, unreadOnly, typeFilter)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get notifications")
	}

	unreadCount, err := s.notifRepo.GetUnreadCount(ctx, userID)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get unread count")
	}

	return notifications, unreadCount, nil
}

// MarkAsRead marks a notification as read
func (s *NotificationService) MarkAsRead(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	return s.notifRepo.MarkAsRead(ctx, notificationID, userID)
}

// MarkAllAsRead marks all notifications as read
func (s *NotificationService) MarkAllAsRead(ctx context.Context, userID uuid.UUID) (int64, error) {
	return s.notifRepo.MarkAllAsRead(ctx, userID)
}

// GetUnreadCount returns unread count
func (s *NotificationService) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	return s.notifRepo.GetUnreadCount(ctx, userID)
}

// DeleteNotification deletes a notification
func (s *NotificationService) DeleteNotification(ctx context.Context, notificationID uuid.UUID, userID uuid.UUID) error {
	return s.notifRepo.DeleteNotification(ctx, notificationID, userID)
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
