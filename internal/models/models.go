package models

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Notification represents a notification
type Notification struct {
	ID         uuid.UUID       `db:"id"`
	UserID     uuid.UUID       `db:"user_id"`
	SourceEventID string       `db:"source_event_id"`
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
	ID             uuid.UUID    `db:"id"`
	UserID         uuid.UUID    `db:"user_id"`
	FCMToken       string       `db:"fcm_token"`
	DeviceType     string       `db:"device_type"`
	DeviceName     NullString   `db:"device_name"`
	AppVersion     NullString   `db:"app_version"`
	IsActive       bool         `db:"is_active"`
	DisabledReason NullString   `db:"disabled_reason"`
	DisabledAt     sql.NullTime `db:"disabled_at"`
	LastActiveAt   time.Time    `db:"last_active_at"`
	CreatedAt      time.Time    `db:"created_at"`
}

// NotificationPreferences represents user notification preferences
type NotificationPreferences struct {
	UserID           uuid.UUID  `db:"user_id"`
	Likes            bool       `db:"likes"`
	Comments         bool       `db:"comments"`
	Follows          bool       `db:"follows"`
	Mentions         bool       `db:"mentions"`
	Replies          bool       `db:"replies"`
	Messages         bool       `db:"messages"`
	VideoUpdates     bool       `db:"video_updates"`
	Marketing        bool       `db:"marketing"`
	QuietHoursStart  NullString `db:"quiet_hours_start"`
	QuietHoursEnd    NullString `db:"quiet_hours_end"`
	Locale           string     `db:"locale"`
	PauseAll         bool       `db:"pause_all"`
	NewGigPostings   bool       `db:"new_gig_postings"`
	QuoteStatusUpdates bool       `db:"quote_status_updates"`
	Newsletter       bool       `db:"newsletter"`
	UpdatedAt        time.Time  `db:"updated_at"`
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

// Scan implements sql.Scanner for nullable UUID database fields.
func (n *NullUUID) Scan(value interface{}) error {
	if value == nil {
		n.UUID = uuid.Nil
		n.Valid = false
		return nil
	}

	switch v := value.(type) {
	case []byte:
		parsed, err := uuid.ParseBytes(v)
		if err != nil {
			return fmt.Errorf("NullUUID scan from bytes: %w", err)
		}
		n.UUID = parsed
		n.Valid = true
		return nil
	case string:
		parsed, err := uuid.Parse(v)
		if err != nil {
			return fmt.Errorf("NullUUID scan from string: %w", err)
		}
		n.UUID = parsed
		n.Valid = true
		return nil
	case uuid.UUID:
		n.UUID = v
		n.Valid = true
		return nil
	default:
		return fmt.Errorf("NullUUID unsupported Scan type %T", value)
	}
}

// Value implements driver.Valuer for nullable UUID fields.
func (n NullUUID) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}
	return n.UUID.String(), nil
}

// Notification type constants
const (
	NotificationTypeLike          = "like"
	NotificationTypeComment       = "comment"
	NotificationTypeFollow        = "follow"
	NotificationTypeMention       = "mention"
	NotificationTypeReply         = "reply"
	NotificationTypeVideoReady    = "video_ready"
	NotificationTypeMilestone     = "milestone"
	NotificationTypeTrending      = "trending"
	NotificationTypeMessage       = "message"
	NotificationTypeNewsletter    = "newsletter"
	NotificationTypeMarketing     = "marketing"
	NotificationTypeNewGigPosting = "new_gig_posting"
	// Gig / gig economy
	NotificationTypeNewQuote        = "new_quote"
	NotificationTypeQuoteAccepted   = "quote_accepted"
	NotificationTypeQuoteRejected   = "quote_rejected"
	NotificationTypeHired         = "hired"
	NotificationTypeGigCompleted  = "gig_completed"
	NotificationTypeGigCancelled  = "gig_cancelled"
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
