package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	alertrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/repository"
	alertstream "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/stream"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type AlertService struct {
	repo  *alertrepo.AlertRepository
	redis *redis.Client
}

func NewAlertService(repo *alertrepo.AlertRepository, redis *redis.Client) *AlertService {
	return &AlertService{repo: repo, redis: redis}
}

func (s *AlertService) ListAlerts(
	ctx context.Context,
	userID uuid.UUID,
	pageSize int,
	cursor string,
	unreadOnly bool,
	kindFilter string,
) ([]alertrepo.AlertThread, string, int, error) {
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	decodedCursor, err := alertrepo.DecodeCursor(cursor)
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
		nextCursor = alertrepo.EncodeCursor(last.UpdatedAt, last.ID)
		threads = threads[:pageSize]
	}
	unreadCount, err := s.repo.CountUnread(ctx, userID, "")
	if err != nil {
		return nil, "", 0, err
	}
	return threads, nextCursor, unreadCount, nil
}

func (s *AlertService) GetThreadByID(ctx context.Context, userID, alertID uuid.UUID) (*alertrepo.AlertThread, error) {
	return s.repo.GetThreadByID(ctx, userID, alertID)
}

func (s *AlertService) GetThreadByAggregateKey(ctx context.Context, userID uuid.UUID, aggregateKey string) (*alertrepo.AlertThread, error) {
	return s.repo.GetThreadByAggregateKey(ctx, userID, aggregateKey)
}

func (s *AlertService) GetUnreadCount(ctx context.Context, userID uuid.UUID) (int, error) {
	return s.repo.CountUnread(ctx, userID, "")
}

func (s *AlertService) UpsertThreadFromEvent(
	ctx context.Context,
	eventID string,
	thread *alertrepo.AlertThread,
	payload map[string]string,
	occurredAt time.Time,
) (*alertrepo.AlertThread, bool, error) {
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
	s.publishStreamEvent(ctx, alertstream.Event{
		EventType:     alertstream.EventTypeUpsertThread,
		UserID:        projected.UserID.String(),
		AlertID:       projected.ID.String(),
		AggregateKey:  projected.AggregateKey,
		ThreadVersion: projected.ThreadVersion,
		OccurredAt:    time.Now().Unix(),
	})
	return projected, true, nil
}

func (s *AlertService) DeleteThreadFromEvent(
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
	if !stored {
		return nil
	}
	if deleted == nil {
		return nil
	}
	s.publishStreamEvent(ctx, alertstream.Event{
		EventType:     alertstream.EventTypeDeleteThread,
		UserID:        userID.String(),
		AlertID:       deleted.ID.String(),
		AggregateKey:  aggregateKey,
		ThreadVersion: deleted.ThreadVersion + 1,
		OccurredAt:    time.Now().Unix(),
	})
	return nil
}

func (s *AlertService) MarkAlertRead(ctx context.Context, userID, alertID uuid.UUID) (*alertrepo.AlertThread, error) {
	thread, err := s.repo.MarkRead(ctx, userID, alertID)
	if err != nil || thread == nil {
		return thread, err
	}
	s.publishStreamEvent(ctx, alertstream.Event{
		EventType:     alertstream.EventTypeUpsertThread,
		UserID:        userID.String(),
		AlertID:       thread.ID.String(),
		AggregateKey:  thread.AggregateKey,
		ThreadVersion: thread.ThreadVersion,
		OccurredAt:    time.Now().Unix(),
	})
	return thread, nil
}

func (s *AlertService) MarkAllAlertsRead(ctx context.Context, userID uuid.UUID) (int64, int64, error) {
	count, err := s.repo.MarkAllRead(ctx, userID)
	if err != nil {
		return 0, 0, err
	}
	version := time.Now().UnixMilli()
	if count > 0 {
		s.publishStreamEvent(ctx, alertstream.Event{
			EventType:     alertstream.EventTypeMarkAllRead,
			UserID:        userID.String(),
			ThreadVersion: version,
			OccurredAt:    time.Now().Unix(),
		})
	}
	return count, version, nil
}

func (s *AlertService) SubscribeStreamEvents(
	ctx context.Context,
	userID uuid.UUID,
) (<-chan alertstream.Event, func() error, error) {
	if s.redis == nil {
		return nil, nil, errors.New("redis is not configured")
	}
	pubsub := s.redis.Subscribe(ctx, alertstream.ChannelName(userID))
	out := make(chan alertstream.Event, 32)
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
				var evt alertstream.Event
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

func (s *AlertService) publishStreamEvent(ctx context.Context, evt alertstream.Event) {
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
	_ = s.redis.Publish(ctx, alertstream.ChannelName(userID), payload).Err()
}
