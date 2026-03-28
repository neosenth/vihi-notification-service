package consumer

import (
	"context"
	"testing"

	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
)

type fakeGigProjectionSource struct {
	snapshots []*GigQuoteProjectionSnapshot
}

func (f *fakeGigProjectionSource) ListGigQuoteProjectionSnapshots(_ context.Context, _ GigQuoteProjectionFilter) ([]*GigQuoteProjectionSnapshot, error) {
	return f.snapshots, nil
}

type mapUserLookupClient struct {
	summaries map[uuid.UUID]*userclient.UserSummary
}

func (m *mapUserLookupClient) GetFollowers(context.Context, uuid.UUID, int, int) ([]uuid.UUID, int64, error) {
	return nil, 0, nil
}

func (m *mapUserLookupClient) GetUserSummary(_ context.Context, userID uuid.UUID) (*userclient.UserSummary, error) {
	return m.summaries[userID], nil
}

func TestProjectionReconcilerAcceptedQuoteRepairsPosterAndQuoterThreads(t *testing.T) {
	posterID := uuid.New()
	quoterID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.New()
	conversationID := uuid.New()

	threadFeed := &fakeThreadFeedService{}
	reconciler := NewProjectionReconciler(
		&fakeGigProjectionSource{
			snapshots: []*GigQuoteProjectionSnapshot{
				{
					QuoteID:             quoteID,
					GigID:               gigID,
					PosterID:            posterID,
					QuoterID:            quoterID,
					GigTitle:            "Fix my fence",
					QuoteAmount:         1200,
					QuoteCurrency:       "INR",
					QuoteStatus:         "accepted",
					QuoteConversationID: uuid.NullUUID{UUID: conversationID, Valid: true},
				},
			},
		},
		threadFeed,
		&mapUserLookupClient{
			summaries: map[uuid.UUID]*userclient.UserSummary{
				posterID: {ID: posterID, Username: "poster", DisplayName: "Poster Person", AvatarURL: "https://cdn.example.com/poster.png"},
				quoterID: {ID: quoterID, Username: "quoter", DisplayName: "Quoter Person", AvatarURL: "https://cdn.example.com/quoter.png"},
			},
		},
	)

	result, err := reconciler.ReconcileGigQuoteThreads(context.Background(), GigQuoteProjectionFilter{})
	if err != nil {
		t.Fatalf("ReconcileGigQuoteThreads returned error: %v", err)
	}
	if result.MatchedQuotes != 1 || result.Upserts != 2 {
		t.Fatalf("unexpected reconcile result: %+v", result)
	}
	if len(threadFeed.upserts) != 2 {
		t.Fatalf("expected two upserts, got %d", len(threadFeed.upserts))
	}

	posterThread, err := threadFeed.GetThreadByAggregateKey(context.Background(), posterID, notificationprojector.QuoteReceivedAggregateKey(posterID.String(), quoteID.String()))
	if err != nil || posterThread == nil {
		t.Fatalf("expected repaired poster thread, got thread=%v err=%v", posterThread, err)
	}
	if posterThread.State != notificationprojector.StateAccepted {
		t.Fatalf("expected poster thread accepted state, got %q", posterThread.State)
	}
	if !posterThread.PrimaryActionType.Valid || posterThread.PrimaryActionType.String != notificationprojector.ActionOpenChat {
		t.Fatalf("expected poster thread open-chat action, got %+v", posterThread.PrimaryActionType)
	}

	quoterThread, err := threadFeed.GetThreadByAggregateKey(context.Background(), quoterID, notificationprojector.QuoteOutcomeAggregateKey(quoterID.String(), quoteID.String()))
	if err != nil || quoterThread == nil {
		t.Fatalf("expected repaired quoter thread, got thread=%v err=%v", quoterThread, err)
	}
	if quoterThread.State != notificationprojector.StateAccepted {
		t.Fatalf("expected quoter thread accepted state, got %q", quoterThread.State)
	}
	if !quoterThread.PrimaryActionType.Valid || quoterThread.PrimaryActionType.String != notificationprojector.ActionOpenChat {
		t.Fatalf("expected quoter thread open-chat action, got %+v", quoterThread.PrimaryActionType)
	}
}

func TestProjectionReconcilerPendingQuoteDeletesStaleOutcomeThread(t *testing.T) {
	posterID := uuid.New()
	quoterID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.New()

	threadFeed := &fakeThreadFeedService{
		threads: map[string]*notificationsrepo.NotificationThread{
			threadKey(quoterID, notificationprojector.QuoteOutcomeAggregateKey(quoterID.String(), quoteID.String())): {
				UserID:       quoterID,
				AggregateKey: notificationprojector.QuoteOutcomeAggregateKey(quoterID.String(), quoteID.String()),
				Kind:         notificationprojector.KindGigQuoteOutcome,
				State:        notificationprojector.StateAccepted,
			},
		},
	}

	reconciler := NewProjectionReconciler(
		&fakeGigProjectionSource{
			snapshots: []*GigQuoteProjectionSnapshot{
				{
					QuoteID:       quoteID,
					GigID:         gigID,
					PosterID:      posterID,
					QuoterID:      quoterID,
					GigTitle:      "Need plumber",
					QuoteAmount:   900,
					QuoteCurrency: "INR",
					QuoteStatus:   "pending",
				},
			},
		},
		threadFeed,
		&mapUserLookupClient{},
	)

	result, err := reconciler.ReconcileGigQuoteThreads(context.Background(), GigQuoteProjectionFilter{})
	if err != nil {
		t.Fatalf("ReconcileGigQuoteThreads returned error: %v", err)
	}
	if result.Upserts != 1 || result.Deletes != 1 {
		t.Fatalf("unexpected reconcile result: %+v", result)
	}

	if _, err := threadFeed.GetThreadByAggregateKey(context.Background(), quoterID, notificationprojector.QuoteOutcomeAggregateKey(quoterID.String(), quoteID.String())); err == nil {
		t.Fatalf("expected stale quoter outcome thread to be deleted")
	}
	posterThread, err := threadFeed.GetThreadByAggregateKey(context.Background(), posterID, notificationprojector.QuoteReceivedAggregateKey(posterID.String(), quoteID.String()))
	if err != nil || posterThread == nil {
		t.Fatalf("expected poster thread to remain present, got thread=%v err=%v", posterThread, err)
	}
	if posterThread.State != notificationprojector.StatePending {
		t.Fatalf("expected poster thread pending state, got %q", posterThread.State)
	}
}
