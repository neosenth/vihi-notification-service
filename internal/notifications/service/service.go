package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	notificationstream "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/stream"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type FeedService struct {
	repo  *notificationsrepo.ThreadRepository
	redis *redis.Client
}

func NewFeedService(repo *notificationsrepo.ThreadRepository, redis *redis.Client) *FeedService {
	return &FeedService{repo: repo, redis: redis}
}

func (s *FeedService) ListNotifications(
	ctx context.Context,
	userID uuid.UUID,
	pageSize int,
	cursor string,
	unreadOnly bool,
	kindFilter string,
) ([]notificationsrepo.NotificationThread, string, int, error) {
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	decodedCursor, err := notificationsrepo.DecodeCursor(cursor)
	if err != nil {
		return nil, "", 0, err
	}
	threads, err := s.repo.ListThreads(ctx, userID, pageSize+1, decodedCursor, unreadOnly, kindFilter)
	if err != nil {
		return nil, "", 0, err
	}
	nextCursor := ""
	if len(threads) > pageSize {
		last := threads[pageSize-1]
		nextCursor = notificationsrepo.EncodeCursor(last.UpdatedAt, last.ID)
		threads = threads[:pageSize]
	}
	unreadCount, err := s.repo.CountUnread(ctx, userID, "")
	if err != nil {
		return nil, "", 0, err
	}
	return threads, nextCursor, unreadCount, nil
}

func (s *FeedService) GetThreadByID(ctx context.Context, userID, notificationID uuid.UUID) (*notificationsrepo.NotificationThread, error) {
	return s.repo.GetThreadByID(ctx, userID, notificationID)
}

func (s *FeedService) GetThreadByAggregateKey(ctx context.Context, userID uuid.UUID, aggregateKey string) (*notificationsrepo.NotificationThread, error) {
	return s.repo.GetThreadByAggregateKey(ctx, userID, aggregateKey)
}

func (s *FeedService) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	return s.repo.CountUnread(ctx, userID, "")
}

func (s *FeedService) UpsertThreadFromEvent(
	ctx context.Context,
	eventID string,
	thread *notificationsrepo.NotificationThread,
	payload map[string]string,
	occurredAt time.Time,
) (*notificationsrepo.NotificationThread, bool, error) {
	if thread == nil {
		return nil, false, errors.New("thread is required")
	}
	projected, stored, err := s.repo.StoreAndUpsertThread(ctx, eventID, thread, payload, occurredAt)
	if err != nil {
		return nil, false, err
	}
	if !stored {
		return projected, false, nil
	}
	s.publishStreamEvent(ctx, notificationstream.Event{
		EventType:      notificationstream.EventTypeUpsertThread,
		UserID:         projected.UserID.String(),
		NotificationID: projected.ID.String(),
		AggregateKey:   projected.AggregateKey,
		ThreadVersion:  projected.ThreadVersion,
		OccurredAt:     time.Now().Unix(),
	})
	return projected, true, nil
}

func (s *FeedService) DeleteThreadFromEvent(
	ctx context.Context,
	eventID string,
	userID uuid.UUID,
	aggregateKey string,
	kind string,
	payload map[string]string,
	occurredAt time.Time,
) error {
	deleted, stored, err := s.repo.StoreAndDeleteThread(ctx, eventID, userID, aggregateKey, kind, payload, occurredAt)
	if err != nil {
		return err
	}
	if !stored || deleted == nil {
		return nil
	}
	s.publishStreamEvent(ctx, notificationstream.Event{
		EventType:      notificationstream.EventTypeDeleteThread,
		UserID:         userID.String(),
		NotificationID: deleted.ID.String(),
		AggregateKey:   aggregateKey,
		ThreadVersion:  deleted.ThreadVersion + 1,
		OccurredAt:     time.Now().Unix(),
	})
	return nil
}

func (s *FeedService) MarkNotificationRead(ctx context.Context, userID, notificationID uuid.UUID) (*notificationsrepo.NotificationThread, error) {
	thread, err := s.repo.MarkRead(ctx, userID, notificationID)
	if err != nil || thread == nil {
		return thread, err
	}
	s.publishStreamEvent(ctx, notificationstream.Event{
		EventType:      notificationstream.EventTypeUpsertThread,
		UserID:         userID.String(),
		NotificationID: thread.ID.String(),
		AggregateKey:   thread.AggregateKey,
		ThreadVersion:  thread.ThreadVersion,
		OccurredAt:     time.Now().Unix(),
	})
	return thread, nil
}

func (s *FeedService) MarkAllNotificationsRead(ctx context.Context, userID uuid.UUID) (int64, int64, error) {
	count, err := s.repo.MarkAllRead(ctx, userID)
	if err != nil {
		return 0, 0, err
	}
	version := time.Now().UnixMilli()
	if count > 0 {
		s.publishStreamEvent(ctx, notificationstream.Event{
			EventType:     notificationstream.EventTypeMarkAllRead,
			UserID:        userID.String(),
			ThreadVersion: version,
			OccurredAt:    time.Now().Unix(),
		})
	}
	return count, version, nil
}

func (s *FeedService) SubscribeStreamEvents(
	ctx context.Context,
	userID uuid.UUID,
) (<-chan notificationstream.Event, func() error, error) {
	if s.redis == nil {
		return nil, nil, errors.New("redis is not configured")
	}
	pubsub := s.redis.Subscribe(ctx, notificationstream.ChannelName(userID))
	out := make(chan notificationstream.Event, 32)
	go func() {
		defer close(out)
		ch := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var evt notificationstream.Event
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

func (s *FeedService) publishStreamEvent(ctx context.Context, evt notificationstream.Event) {
	if s.redis == nil {
		return
	}
	userID, err := uuid.Parse(evt.UserID)
	if err != nil {
		return
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return
	}
	_ = s.redis.Publish(ctx, notificationstream.ChannelName(userID), payload).Err()
}
