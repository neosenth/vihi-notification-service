package models

import (
	"database/sql"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Notification represents a notification
type Notification struct {
	ID         uuid.UUID       `db:"id"`
	UserID     uuid.UUID       `db:"user_id"`
	Type       string          `db:"type"`
	Title      string          `db:"title"`
	Body       NullString      `db:"body"`
	Data       json.RawMessage `db:"data"`
	ActorID    NullUUID        `db:"actor_id"`
	TargetType NullString      `db:"target_type"`
	TargetID   NullUUID        `db:"target_id"`
	Priority   string          `db:"priority"`
	IsRead     bool            `db:"is_read"`
	CreatedAt  time.Time       `db:"created_at"`
}

// Device represents a user device
type Device struct {
	ID           uuid.UUID  `db:"id"`
	UserID       uuid.UUID  `db:"user_id"`
	FCMToken     string     `db:"fcm_token"`
	DeviceType   string     `db:"device_type"`
	DeviceName   NullString `db:"device_name"`
	AppVersion   NullString `db:"app_version"`
	LastActiveAt time.Time  `db:"last_active_at"`
	CreatedAt    time.Time  `db:"created_at"`
}

// NotificationPreferences represents user notification preferences
type NotificationPreferences struct {
	UserID          uuid.UUID  `db:"user_id"`
	Likes           bool       `db:"likes"`
	Comments        bool       `db:"comments"`
	Follows         bool       `db:"follows"`
	Mentions        bool       `db:"mentions"`
	Replies         bool       `db:"replies"`
	Messages        bool       `db:"messages"`
	VideoUpdates    bool       `db:"video_updates"`
	Marketing       bool       `db:"marketing"`
	QuietHoursStart NullString `db:"quiet_hours_start"`
	QuietHoursEnd   NullString `db:"quiet_hours_end"`
	UpdatedAt       time.Time  `db:"updated_at"`
}

// NullString is a helper type for nullable strings
type NullString struct {
	sql.NullString
}

// NullUUID is a helper type for nullable UUIDs
type NullUUID struct {
	UUID  uuid.UUID
	Valid bool
}

// Notification type constants
const (
	NotificationTypeLike       = "like"
	NotificationTypeComment    = "comment"
	NotificationTypeFollow     = "follow"
	NotificationTypeMention    = "mention"
	NotificationTypeReply      = "reply"
	NotificationTypeVideoReady = "video_ready"
	NotificationTypeMilestone  = "milestone"
	NotificationTypeTrending   = "trending"
	NotificationTypeMessage    = "message"
	// Job / gig economy
	NotificationTypeNewBid        = "new_bid"
	NotificationTypeBidAccepted   = "bid_accepted"
	NotificationTypeBidRejected   = "bid_rejected"
	NotificationTypeHired         = "hired"
	NotificationTypeJobCompleted  = "job_completed"
	NotificationTypeJobCancelled  = "job_cancelled"
	NotificationTypeSmartMessage  = "smart_message"
	NotificationTypeQuotaRefunded = "quota_refunded"
)

// Priority constants
const (
	PriorityLow    = "low"
	PriorityNormal = "normal"
	PriorityHigh   = "high"
)

// Device type constants
const (
	DeviceTypeIOS     = "ios"
	DeviceTypeAndroid = "android"
	DeviceTypeWeb     = "web"
)
