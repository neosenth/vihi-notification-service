package stream

import "github.com/google/uuid"

const (
	ChannelNamespace = "notifications:stream"

	EventTypeUpsertThread = "UPSERT_THREAD"
	EventTypeDeleteThread = "DELETE_THREAD"
	EventTypeMarkAllRead  = "MARK_ALL_READ"
)

type Event struct {
	EventType      string `json:"event_type"`
	UserID         string `json:"user_id"`
	NotificationID string `json:"notification_id,omitempty"`
	AggregateKey   string `json:"aggregate_key,omitempty"`
	ThreadVersion  int64  `json:"thread_version,omitempty"`
	OccurredAt     int64  `json:"occurred_at"`
}

func ChannelName(userID uuid.UUID) string {
	return ChannelNamespace + ":" + userID.String()
}
