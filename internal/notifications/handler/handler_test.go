package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"github.com/google/uuid"
)

type fakeWorkflowHydrator struct {
	views []*gigv1.WorkflowNotificationView
	err   error
}

func (f *fakeWorkflowHydrator) BatchGetWorkflowNotificationViews(
	context.Context,
	[]*gigv1.WorkflowNotificationRef,
) ([]*gigv1.WorkflowNotificationView, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.views, nil
}

func TestHydrateThreadsForResponseOverlaysWorkflowView(t *testing.T) {
	viewerID := uuid.New()
	thread := workflowThreadFixture(viewerID)
	handler := &NotificationHandler{
		gigHydrator: &fakeWorkflowHydrator{
			views: []*gigv1.WorkflowNotificationView{
				{
					Ref: &gigv1.WorkflowNotificationRef{
						WorkflowInstanceId: "wf-1",
						ViewerId:           viewerID.String(),
						QuoteId:            "quote-1",
						GigId:              "gig-1",
					},
					ConversationId: "6a8423c2-437d-4c05-97c6-cd884650845d",
					State:          "completed",
					Title:          "Ready to review",
					Body:           "This gig is complete.",
					GigTitle:       "MacBook repair",
					ContentId:      "content-1",
					Actions: []*gigv1.WorkflowNotificationAction{
						{Key: "OPEN_RATING", Label: "Rate Now", Style: "primary", DeepLink: "vihi://gig/gig-1/rate", Enabled: true},
					},
				},
			},
		},
	}

	got := handler.hydrateThreadsForResponse(context.Background(), viewerID, []notificationsrepo.NotificationThread{thread})
	if len(got) != 1 {
		t.Fatalf("expected one thread, got %d", len(got))
	}
	hydrated := got[0]
	if hydrated.State != "completed" {
		t.Fatalf("expected completed state, got %q", hydrated.State)
	}
	if hydrated.Title != "Ready to review" {
		t.Fatalf("expected hydrated title, got %q", hydrated.Title)
	}
	if !hydrated.PrimaryActionType.Valid || hydrated.PrimaryActionType.String != notificationprojector.ActionOpenRating {
		t.Fatalf("expected OPEN_RATING action, got %+v", hydrated.PrimaryActionType)
	}
	meta := decodeThreadMetadata(hydrated.Metadata)
	if meta["workflow_instance_id"] != "wf-1" {
		t.Fatalf("expected workflow id in metadata, got %q", meta["workflow_instance_id"])
	}
}

func TestHydrateThreadsForResponseFailsClosedWhenHydrationErrors(t *testing.T) {
	viewerID := uuid.New()
	thread := workflowThreadFixture(viewerID)
	handler := &NotificationHandler{
		gigHydrator: &fakeWorkflowHydrator{err: errors.New("boom")},
	}

	got := handler.hydrateThreadsForResponse(context.Background(), viewerID, []notificationsrepo.NotificationThread{thread})
	if len(got) != 1 {
		t.Fatalf("expected one thread, got %d", len(got))
	}
	hydrated := got[0]
	if !stringsEqual(hydrated.Title, thread.Title) {
		t.Fatalf("expected title to remain unchanged, got %q", hydrated.Title)
	}
	if hydrated.PrimaryActionType.Valid || hydrated.SecondaryActionType.Valid {
		t.Fatalf("expected workflow actions to be cleared, got primary=%+v secondary=%+v", hydrated.PrimaryActionType, hydrated.SecondaryActionType)
	}
}

func workflowThreadFixture(viewerID uuid.UUID) notificationsrepo.NotificationThread {
	metadata, _ := json.Marshal(map[string]string{
		"workflow_instance_id": "wf-1",
		"quote_id":             "quote-1",
		"gig_id":               "gig-1",
	})
	return notificationsrepo.NotificationThread{
		ID:           uuid.New(),
		UserID:       viewerID,
		AggregateKey: "gig.quote.outcome:" + viewerID.String() + ":quote-1",
		Kind:         notificationprojector.KindGigQuoteOutcome,
		State:        notificationprojector.StateAccepted,
		Title:        "Quote accepted",
		Body:         "Your quote was accepted",
		Metadata:     metadata,
		PrimaryActionType: basemodels.NullString{
			NullString: sql.NullString{String: notificationprojector.ActionOpenChat, Valid: true},
		},
		PrimaryActionLabel: basemodels.NullString{
			NullString: sql.NullString{String: "Chat", Valid: true},
		},
		SecondaryActionType: basemodels.NullString{
			NullString: sql.NullString{String: notificationprojector.ActionOpenGig, Valid: true},
		},
		SecondaryActionLabel: basemodels.NullString{
			NullString: sql.NullString{String: "View Gig", Valid: true},
		},
	}
}

func stringsEqual(left, right string) bool {
	return left == right
}
