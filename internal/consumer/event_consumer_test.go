package consumer

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
)

func TestActorNameFromFields(t *testing.T) {
	if got := actorNameFromFields("Display Name", "username"); got != "Display" {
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
	if notifier.calls[0].data["actor_display_name"] != "Poster" {
		t.Fatalf("expected actor display name to be populated, got %q", notifier.calls[0].data["actor_display_name"])
	}
}

func TestHandleChatMessageEventSkipsWorkflowSmartNotifications(t *testing.T) {
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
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
}

func TestHandleInteractionCloudEventFallsBackToCloudEventID(t *testing.T) {
	t.Parallel()

	ownerID := uuid.New()
	actorID := uuid.New()
	contentID := uuid.New()
	notifier := &fakeNotificationService{}
	consumer := &EventConsumer{
		notifService: notifier,
	}

	payload, err := json.Marshal(cloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        interactionEventTypeLikeCreated,
		Source:      "test",
		ID:          "ce-like-1",
		Time:        time.Now().UTC().Format(time.RFC3339),
		Data: mustJSONMarshal(t, interactionLikeData{
			UserID:      actorID.String(),
			ContentID:   contentID.String(),
			IsLiked:     true,
			OwnerID:     ownerID.String(),
			DisplayName: "Actor",
		}),
	})
	if err != nil {
		t.Fatalf("marshal cloud event: %v", err)
	}

	if err := consumer.handleInteractionCloudEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleInteractionCloudEvent returned error: %v", err)
	}

	if len(notifier.calls) != 1 {
		t.Fatalf("expected one notification call, got %d", len(notifier.calls))
	}
	if notifier.calls[0].data["event_id"] != "ce-like-1" {
		t.Fatalf("expected event_id fallback to cloud event id, got %q", notifier.calls[0].data["event_id"])
	}
}

func TestResolveActorIdentityEnrichesMissingFieldsFromUserSummary(t *testing.T) {
	actorID := uuid.New()
	users := &fakeUserLookupClient{
		summary: &userclient.UserSummary{
			ID:          actorID,
			Username:    "anuj_upadhyay",
			DisplayName: "Anuj Upadhyay",
			AvatarURL:   "https://cdn.example.com/anuj.png",
		},
	}
	consumer := &EventConsumer{userClient: users}

	displayName, username, avatarURL := consumer.resolveActorIdentity(
		context.Background(),
		actorID,
		"",
		"",
		"",
	)

	if displayName != "Anuj" {
		t.Fatalf("expected first-name display name, got %q", displayName)
	}
	if username != "anuj_upadhyay" {
		t.Fatalf("expected username from summary, got %q", username)
	}
	if avatarURL != "https://cdn.example.com/anuj.png" {
		t.Fatalf("expected avatar url from summary, got %q", avatarURL)
	}
	if users.getUserSummaryCalls != 1 {
		t.Fatalf("expected one summary lookup, got %d", users.getUserSummaryCalls)
	}
}

func TestResolveActorIdentityCachesUserSummaryLookups(t *testing.T) {
	actorID := uuid.New()
	users := &fakeUserLookupClient{
		summary: &userclient.UserSummary{
			ID:          actorID,
			Username:    "anuj_upadhyay",
			DisplayName: "Anuj Upadhyay",
			AvatarURL:   "https://cdn.example.com/anuj.png",
		},
	}
	consumer := &EventConsumer{userClient: users}

	consumer.resolveActorIdentity(context.Background(), actorID, "", "", "")
	consumer.resolveActorIdentity(context.Background(), actorID, "", "", "")

	if users.getUserSummaryCalls != 1 {
		t.Fatalf("expected cached lookup after first summary fetch, got %d calls", users.getUserSummaryCalls)
	}
}

type fakeNotificationService struct {
	allowed map[uuid.UUID]bool
	calls   []notificationCall
}

type notificationCall struct {
	userID    uuid.UUID
	notifType string
	title     string
	body      string
	data      map[string]string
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

type fakeUserLookupClient struct {
	followersByOffset   map[int][]uuid.UUID
	getFollowersCalls   int
	getUserSummaryCalls int
	summary             *userclient.UserSummary
}

func (f *fakeUserLookupClient) GetFollowers(
	_ context.Context,
	_ uuid.UUID,
	_ int,
	offset int,
) ([]uuid.UUID, int64, error) {
	f.getFollowersCalls++
	items := f.followersByOffset[offset]
	return items, int64(len(items)), nil
}

func (f *fakeUserLookupClient) GetUserSummary(
	_ context.Context,
	_ uuid.UUID,
) (*userclient.UserSummary, error) {
	f.getUserSummaryCalls++
	return f.summary, nil
}

func mustJSONMarshal(t *testing.T, value interface{}) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return payload
}
