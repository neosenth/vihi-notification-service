package consumer

import (
	"context"
	"testing"

	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
)

type fakeChatProjectionSource struct {
	snapshots []*ChatSmartProjectionSnapshot
}

func (f *fakeChatProjectionSource) ListChatSmartProjectionSnapshots(_ context.Context, _ ChatSmartProjectionFilter) ([]*ChatSmartProjectionSnapshot, error) {
	return f.snapshots, nil
}

func TestChatProjectionReconcilerRepairsSharedSmartThread(t *testing.T) {
	viewerID := uuid.New()
	senderID := uuid.New()
	conversationID := uuid.New()
	workflowID := uuid.New()
	gigID := uuid.New()

	threadFeed := &fakeThreadFeedService{}
	reconciler := NewChatProjectionReconciler(
		&fakeChatProjectionSource{
			snapshots: []*ChatSmartProjectionSnapshot{
				{
					ViewerID:           viewerID.String(),
					SenderID:           senderID.String(),
					ConversationID:     conversationID.String(),
					WorkflowInstanceID: workflowID.String(),
					SmartProjectionKey: "workflow:" + workflowID.String() + ":milestone:1",
					SmartVersion:       3,
					GigID:              gigID.String(),
					SmartCardJSON: `{
						"workflow_instance_id":"` + workflowID.String() + `",
						"gig_id":"` + gigID.String() + `",
						"conversation_id":"` + conversationID.String() + `",
						"workflow_state":"GIG_WORKFLOW_STATE_AWAITING_START_APPROVAL",
						"version":3,
						"projection_key":"workflow:` + workflowID.String() + `:milestone:1",
						"title":"Start requested",
						"body":"The quoter asked to start the gig.",
						"state_label":"Awaiting approval"
					}`,
				},
			},
		},
		threadFeed,
		&mapUserLookupClient{
			summaries: map[uuid.UUID]*userclient.UserSummary{
				senderID: {ID: senderID, Username: "worker", DisplayName: "Worker Person", AvatarURL: "https://cdn.example.com/worker.png"},
			},
		},
	)

	result, err := reconciler.ReconcileSmartGigThreads(context.Background(), ChatSmartProjectionFilter{})
	if err != nil {
		t.Fatalf("ReconcileSmartGigThreads returned error: %v", err)
	}
	if result.Upserts != 1 {
		t.Fatalf("expected one smart-thread upsert, got %+v", result)
	}

	thread, err := threadFeed.GetThreadByAggregateKey(
		context.Background(),
		viewerID,
		notificationprojector.SmartGigAggregateKey(viewerID.String(), "workflow:"+workflowID.String()+":milestone:1"),
	)
	if err != nil || thread == nil {
		t.Fatalf("expected smart thread, got thread=%v err=%v", thread, err)
	}
	if thread.State != notificationprojector.StatePending {
		t.Fatalf("expected pending smart thread state, got %q", thread.State)
	}
	if !thread.PrimaryActionType.Valid || thread.PrimaryActionType.String != notificationprojector.ActionOpenChat {
		t.Fatalf("expected open-chat action, got %+v", thread.PrimaryActionType)
	}
}

func TestChatProjectionReconcilerRepairsViewerTargetedSmartThread(t *testing.T) {
	viewerID := uuid.New()
	senderID := uuid.New()
	conversationID := uuid.New()
	workflowID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.New()

	threadFeed := &fakeThreadFeedService{}
	reconciler := NewChatProjectionReconciler(
		&fakeChatProjectionSource{
			snapshots: []*ChatSmartProjectionSnapshot{
				{
					ViewerID:           viewerID.String(),
					SenderID:           senderID.String(),
					ConversationID:     conversationID.String(),
					WorkflowInstanceID: workflowID.String(),
					SmartProjectionKey: "workflow:" + workflowID.String() + ":milestone:2",
					SmartVersion:       5,
					GigID:              gigID.String(),
					SmartCardJSON: `{
						"workflow_instance_id":"` + workflowID.String() + `",
						"gig_id":"` + gigID.String() + `",
						"quote_id":"` + quoteID.String() + `",
						"conversation_id":"` + conversationID.String() + `",
						"workflow_state":"GIG_WORKFLOW_STATE_COMPLETED",
						"version":5,
						"projection_key":"workflow:` + workflowID.String() + `:milestone:2",
						"title":"Gig completed",
						"body":"Work has been marked complete.",
						"state_label":"Completed"
					}`,
				},
			},
		},
		threadFeed,
		&mapUserLookupClient{
			summaries: map[uuid.UUID]*userclient.UserSummary{
				senderID: {ID: senderID, Username: "poster", DisplayName: "Poster Person", AvatarURL: "https://cdn.example.com/poster.png"},
			},
		},
	)

	result, err := reconciler.ReconcileSmartGigThreads(context.Background(), ChatSmartProjectionFilter{})
	if err != nil {
		t.Fatalf("ReconcileSmartGigThreads returned error: %v", err)
	}
	if result.Upserts != 1 {
		t.Fatalf("expected one smart-thread upsert, got %+v", result)
	}

	thread, err := threadFeed.GetThreadByAggregateKey(
		context.Background(),
		viewerID,
		notificationprojector.SmartGigAggregateKey(viewerID.String(), "workflow:"+workflowID.String()+":milestone:2"),
	)
	if err != nil || thread == nil {
		t.Fatalf("expected targeted smart thread, got thread=%v err=%v", thread, err)
	}
	if thread.State != notificationprojector.StateCompleted {
		t.Fatalf("expected completed smart thread state, got %q", thread.State)
	}
	if !thread.QuoteID.Valid || thread.QuoteID.UUID != quoteID {
		t.Fatalf("expected quote id to be preserved, got %+v", thread.QuoteID)
	}
}
