package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	notificationprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/projector"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
)

func TestActorNameFromFields(t *testing.T) {
	if got := actorNameFromFields("Display Name", "username"); got != "Display Name" {
		t.Fatalf("expected display name, got %q", got)
	}
	if got := actorNameFromFields("", "username"); got != "username" {
		t.Fatalf("expected username fallback, got %q", got)
	}
	if got := actorNameFromFields("", ""); got != "" {
		t.Fatalf("expected empty fallback, got %q", got)
	}
}

func TestUserFollowEventDataParsesViewerFollowState(t *testing.T) {
	payload := []byte(`{"follower_id":"actor-1","following_id":"viewer-1","viewer_follows_actor":true}`)

	var data userFollowEventData
	if err := json.Unmarshal(payload, &data); err != nil {
		t.Fatalf("unmarshal follow payload: %v", err)
	}
	if data.ViewerFollowsActor == nil || !*data.ViewerFollowsActor {
		t.Fatalf("expected viewer follow state to be true, got %+v", data.ViewerFollowsActor)
	}
}

func TestFanOutNewGigPostingPushHonorsEligibleFollowers(t *testing.T) {
	posterID := uuid.New()
	eligibleFollowerID := uuid.New()
	disabledFollowerID := uuid.New()
	gigID := uuid.New()

	notifier := &fakeNotificationService{
		allowed: map[uuid.UUID]bool{
			eligibleFollowerID: true,
			disabledFollowerID: false,
		},
	}
	users := &fakeUserLookupClient{
		followersByOffset: map[int][]uuid.UUID{
			0: {posterID, eligibleFollowerID, disabledFollowerID},
		},
		summary: &userclient.UserSummary{
			ID:          posterID,
			Username:    "poster",
			DisplayName: "Poster Person",
			AvatarURL:   "https://cdn.example.com/poster.png",
		},
	}
	consumer := &EventConsumer{
		notifService: notifier,
		userClient:   users,
	}

	err := consumer.fanOutNewGigPostingPush(
		context.Background(),
		posterID,
		gigID,
		gigEventPayload{
			GigID:    gigID.String(),
			PosterID: posterID.String(),
			GigTitle: "Fence repair",
		},
		map[string]string{
			"gig_id":   gigID.String(),
			"event_id": "gig-created-1",
		},
	)
	if err != nil {
		t.Fatalf("fanOutNewGigPostingPush returned error: %v", err)
	}

	if users.getFollowersCalls != 1 {
		t.Fatalf("expected one followers lookup, got %d", users.getFollowersCalls)
	}
	if len(notifier.calls) != 1 {
		t.Fatalf("expected one notification call, got %d", len(notifier.calls))
	}
	if notifier.calls[0].userID != eligibleFollowerID {
		t.Fatalf("expected eligible follower to receive notification, got %s", notifier.calls[0].userID)
	}
	if notifier.calls[0].notifType != models.NotificationTypeNewGigPosting {
		t.Fatalf("expected notif type %q, got %q", models.NotificationTypeNewGigPosting, notifier.calls[0].notifType)
	}
	if notifier.calls[0].data["actor_display_name"] != "Poster Person" {
		t.Fatalf("expected actor display name to be populated, got %q", notifier.calls[0].data["actor_display_name"])
	}
}

func TestHandleChatMessageEventSkipsWorkflowSmartNotifications(t *testing.T) {
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
		feedService:  &fakeThreadFeedService{},
	}
	recipientID := uuid.New()
	payload, err := json.Marshal(cloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        chatEventTypeMessageSent,
		Source:      "test",
		ID:          "evt-1",
		Time:        time.Now().UTC().Format(time.RFC3339),
		Data: mustJSONMarshal(t, chatMessageEventData{
			MessageID:          "msg-1",
			ConversationID:     uuid.NewString(),
			WorkflowInstanceID: uuid.NewString(),
			SmartProjectionKey: "workflow:wf-1:viewer:user:active",
			RecipientID:        recipientID.String(),
			SenderID:           uuid.NewString(),
			SenderDisplayName:  "Worker",
			MessageType:        "MESSAGE_TYPE_SMART",
			SmartCard:          "{}",
		}),
	})
	if err != nil {
		t.Fatalf("marshal cloud event: %v", err)
	}

	if err := consumer.handleChatMessageEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleChatMessageEvent returned error: %v", err)
	}

	notifier := consumer.notifService.(*fakeNotificationService)
	if len(notifier.calls) != 0 {
		t.Fatalf("expected no push notifications, got %d", len(notifier.calls))
	}
	feed := consumer.feedService.(*fakeThreadFeedService)
	if len(feed.upserts) != 0 {
		t.Fatalf("expected no notification threads, got %d", len(feed.upserts))
	}
}

type fakeNotificationService struct {
	allowed        map[uuid.UUID]bool
	calls          []notificationCall
	patchCalls     int
	bulkPatchCalls int
}

type notificationCall struct {
	userID    uuid.UUID
	notifType string
	title     string
	body      string
	data      map[string]string
}

type fakeThreadFeedService struct {
	threads map[string]*notificationsrepo.NotificationThread
	upserts []notificationsrepo.NotificationThread
}

func (f *fakeNotificationService) CreateNotification(
	_ context.Context,
	userID uuid.UUID,
	notifType string,
	title, body string,
	data map[string]string,
	_, _ uuid.UUID,
	_ string,
	_ string,
) error {
	if allowed, ok := f.allowed[userID]; ok && !allowed {
		return nil
	}
	f.calls = append(f.calls, notificationCall{
		userID:    userID,
		notifType: notifType,
		title:     title,
		body:      body,
		data:      data,
	})
	return nil
}

func (f *fakeNotificationService) PatchNotificationData(
	context.Context,
	uuid.UUID,
	string,
	*uuid.UUID,
	*uuid.UUID,
	map[string]string,
) error {
	f.patchCalls++
	return nil
}

func (f *fakeNotificationService) BulkPatchNotificationData(
	context.Context,
	uuid.UUID,
	string,
	uuid.UUID,
	map[string]string,
) error {
	f.bulkPatchCalls++
	return nil
}

func (f *fakeThreadFeedService) UpsertThreadFromEvent(
	_ context.Context,
	_ string,
	thread *notificationsrepo.NotificationThread,
	_ map[string]string,
	_ time.Time,
) (*notificationsrepo.NotificationThread, bool, error) {
	if thread == nil {
		return nil, true, nil
	}
	copied := *thread
	f.upserts = append(f.upserts, copied)
	if f.threads == nil {
		f.threads = map[string]*notificationsrepo.NotificationThread{}
	}
	f.threads[threadKey(thread.UserID, thread.AggregateKey)] = &copied
	return &copied, true, nil
}

func (f *fakeThreadFeedService) DeleteThreadFromEvent(
	_ context.Context,
	_ string,
	userID uuid.UUID,
	aggregateKey string,
	_ string,
	_ map[string]string,
	_ time.Time,
) error {
	if f.threads != nil {
		delete(f.threads, threadKey(userID, aggregateKey))
	}
	return nil
}

func (f *fakeThreadFeedService) GetThreadByAggregateKey(
	_ context.Context,
	userID uuid.UUID,
	aggregateKey string,
) (*notificationsrepo.NotificationThread, error) {
	if thread, ok := f.threads[threadKey(userID, aggregateKey)]; ok {
		copied := *thread
		return &copied, nil
	}
	return nil, sql.ErrNoRows
}

func threadKey(userID uuid.UUID, aggregateKey string) string {
	return userID.String() + ":" + aggregateKey
}

func mustJSONMarshal(t *testing.T, value any) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return payload
}

type fakeUserLookupClient struct {
	followersByOffset map[int][]uuid.UUID
	summary           *userclient.UserSummary
	getFollowersCalls int
}

func (f *fakeUserLookupClient) GetFollowers(
	_ context.Context,
	_ uuid.UUID,
	limit, offset int,
) ([]uuid.UUID, int64, error) {
	f.getFollowersCalls++
	ids := f.followersByOffset[offset]
	total := int64(0)
	for _, page := range f.followersByOffset {
		total += int64(len(page))
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, total, nil
}

func (f *fakeUserLookupClient) GetUserSummary(
	_ context.Context,
	_ uuid.UUID,
) (*userclient.UserSummary, error) {
	return f.summary, nil
}

func TestHandleGigEvent_QuoteAcceptedCreatesImmutableOutcomeOnly(t *testing.T) {
	posterID := uuid.New()
	quoterID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.NewString()
	threadFeed := &fakeThreadFeedService{}
	consumer := &EventConsumer{notifService: &fakeNotificationService{}, feedService: threadFeed}
	payload, err := json.Marshal(gigEventPayload{
		Event:          gigEventQuoteAccepted,
		EventID:        "gig-accepted-1",
		GigID:          gigID.String(),
		QuoteID:        quoteID,
		PosterID:       posterID.String(),
		QuoterID:       quoterID.String(),
		ConversationID: uuid.NewString(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	notifier := consumer.notifService.(*fakeNotificationService)
	if err := consumer.handleGigEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleGigEvent returned error: %v", err)
	}
	if notifier.patchCalls != 0 {
		t.Fatalf("expected no legacy patch calls, got %d", notifier.patchCalls)
	}
	if notifier.bulkPatchCalls != 0 {
		t.Fatalf("expected no legacy bulk patch calls, got %d", notifier.bulkPatchCalls)
	}
	if len(notifier.calls) != 1 {
		t.Fatalf("expected one user-facing notification, got %d", len(notifier.calls))
	}
	if notifier.calls[0].userID != quoterID {
		t.Fatalf("expected accepted outcome for quoter, got %s", notifier.calls[0].userID)
	}
	if len(threadFeed.upserts) != 1 {
		t.Fatalf("expected exactly one immutable outcome thread, got %d", len(threadFeed.upserts))
	}
	thread := threadFeed.upserts[0]
	if thread.Kind != notificationprojector.KindGigQuoteOutcome {
		t.Fatalf("expected quote outcome kind, got %q", thread.Kind)
	}
	if thread.UserID != quoterID {
		t.Fatalf("expected thread for quoter, got %s", thread.UserID)
	}
	if thread.PrimaryActionType.Valid || thread.SecondaryActionType.Valid {
		t.Fatalf("expected no server-side workflow actions, got primary=%+v secondary=%+v", thread.PrimaryActionType, thread.SecondaryActionType)
	}
}

func TestHandleGigEvent_IgnoresPostAcceptanceWorkflowStages(t *testing.T) {
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
		feedService:  &fakeThreadFeedService{},
	}
	payload, err := json.Marshal(gigEventPayload{
		Event:          gigEventCompleted,
		EventID:        "gig-completed-1",
		GigID:          uuid.NewString(),
		QuoteID:        uuid.NewString(),
		PosterID:       uuid.NewString(),
		WorkerID:       uuid.NewString(),
		ConversationID: uuid.NewString(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := consumer.handleGigEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleGigEvent returned error: %v", err)
	}
	notifier := consumer.notifService.(*fakeNotificationService)
	if len(notifier.calls) != 0 {
		t.Fatalf("expected no notifications for post-acceptance workflow stage, got %d", len(notifier.calls))
	}
	feed := consumer.feedService.(*fakeThreadFeedService)
	if len(feed.upserts) != 0 {
		t.Fatalf("expected no notification threads for post-acceptance workflow stage, got %d", len(feed.upserts))
	}
}

func TestHandleFollowEvent_CreatesImmutableFollowThread(t *testing.T) {
	viewerID := uuid.New()
	actorID := uuid.New()
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
		feedService:  &fakeThreadFeedService{},
	}
	payload, err := json.Marshal(cloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        userEventTypeFollowCreated,
		Source:      "test",
		ID:          "follow-1",
		Time:        time.Now().UTC().Format(time.RFC3339),
		Data: mustJSONMarshal(t, userFollowEventData{
			FollowerID:          actorID.String(),
			FollowingID:         viewerID.String(),
			FollowerDisplayName: "Actor Person",
			FollowerUsername:    "actor_person",
			FollowerAvatarURL:   "https://cdn.example.com/actor.png",
		}),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	if err := consumer.handleFollowEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleFollowEvent returned error: %v", err)
	}
	notifier := consumer.notifService.(*fakeNotificationService)
	if notifier.patchCalls != 0 || notifier.bulkPatchCalls != 0 {
		t.Fatalf("expected no follow-state mutation calls, got patch=%d bulk=%d", notifier.patchCalls, notifier.bulkPatchCalls)
	}
	feed := consumer.feedService.(*fakeThreadFeedService)
	if len(feed.upserts) != 1 {
		t.Fatalf("expected one immutable follow thread, got %d", len(feed.upserts))
	}
	thread := feed.upserts[0]
	if thread.Kind != notificationprojector.KindFollowReceived {
		t.Fatalf("expected follow_received kind, got %q", thread.Kind)
	}
	if thread.PrimaryActionType.Valid || thread.SecondaryActionType.Valid {
		t.Fatalf("expected no server actions, got primary=%+v secondary=%+v", thread.PrimaryActionType, thread.SecondaryActionType)
	}
}

func TestHandleInteractionLike_UsesContentIdentity(t *testing.T) {
	ownerID := uuid.New()
	actorID := uuid.New()
	contentID := uuid.New()
	notifier := &fakeNotificationService{}
	consumer := &EventConsumer{notifService: notifier}

	err := consumer.handleInteractionLike(context.Background(), interactionLikeData{
		EventID:   "like-1",
		EventType: interactionEventTypeLikeCreated,
		UserID:    actorID.String(),
		ContentID: contentID.String(),
		OwnerID:   ownerID.String(),
		IsLiked:   true,
	})
	if err != nil {
		t.Fatalf("handleInteractionLike returned error: %v", err)
	}
	if len(notifier.calls) != 1 {
		t.Fatalf("expected one notification, got %d", len(notifier.calls))
	}
	if notifier.calls[0].data["content_id"] != contentID.String() {
		t.Fatalf("expected content_id metadata, got %+v", notifier.calls[0].data)
	}
}
