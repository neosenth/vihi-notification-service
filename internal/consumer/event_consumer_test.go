package consumer

import (
	"context"
	"encoding/json"
	"strings"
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

func TestHandleProviderApplicationDecision(t *testing.T) {
	cases := []struct {
		name       string
		eventType  string
		reason     string
		wantType   string
		wantInBody string
	}{
		{"approved", userEventTypeProviderApproved, "", models.NotificationTypeProviderApproved, "approved"},
		{"rejected with reason", userEventTypeProviderRejected, "blurry selfie", models.NotificationTypeProviderRejected, "blurry selfie"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			userID := uuid.New()
			notifier := &fakeNotificationService{}
			consumer := &EventConsumer{notifService: notifier}

			payload, err := json.Marshal(cloudEventEnvelope{
				SpecVersion: "1.0",
				Type:        tc.eventType,
				Source:      "test",
				ID:          "ce-prov-1",
				Time:        time.Now().UTC().Format(time.RFC3339),
				Data: mustJSONMarshal(t, providerApplicationDecisionData{
					EventID: "ce-prov-1",
					UserID:  userID.String(),
					Action:  "x",
					Reason:  tc.reason,
				}),
			})
			if err != nil {
				t.Fatalf("marshal cloud event: %v", err)
			}

			if err := consumer.handleProviderApplicationDecision(context.Background(), payload); err != nil {
				t.Fatalf("handler returned error: %v", err)
			}
			if len(notifier.calls) != 1 {
				t.Fatalf("expected one notification, got %d", len(notifier.calls))
			}
			call := notifier.calls[0]
			if call.userID != userID {
				t.Fatalf("expected recipient %s, got %s", userID, call.userID)
			}
			if call.notifType != tc.wantType {
				t.Fatalf("expected type %q, got %q", tc.wantType, call.notifType)
			}
			if !strings.Contains(call.body, tc.wantInBody) {
				t.Fatalf("expected body to contain %q, got %q", tc.wantInBody, call.body)
			}
			if call.data["event_id"] != "ce-prov-1" {
				t.Fatalf("expected event_id ce-prov-1, got %q", call.data["event_id"])
			}
		})
	}
}

// A non-provider event type is ignored by the provider handler (no-op).
func TestHandleProviderApplicationDecisionIgnoresOtherTypes(t *testing.T) {
	notifier := &fakeNotificationService{}
	consumer := &EventConsumer{notifService: notifier}
	payload, _ := json.Marshal(cloudEventEnvelope{
		SpecVersion: "1.0",
		Type:        userEventTypeFollowCreated,
		ID:          "ce-x",
		Time:        time.Now().UTC().Format(time.RFC3339),
		Data:        mustJSONMarshal(t, map[string]string{"x": "y"}),
	})
	if err := consumer.handleProviderApplicationDecision(context.Background(), payload); err != nil {
		t.Fatalf("expected nil for non-provider type, got %v", err)
	}
	if len(notifier.calls) != 0 {
		t.Fatalf("expected no notification, got %d", len(notifier.calls))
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

func assertNotificationCall(
	t *testing.T,
	call notificationCall,
	wantUserID uuid.UUID,
	wantType string,
	wantBody string,
) {
	t.Helper()
	if call.userID != wantUserID {
		t.Fatalf("expected recipient %s, got %s", wantUserID, call.userID)
	}
	if call.notifType != wantType {
		t.Fatalf("expected notif type %q, got %q", wantType, call.notifType)
	}
	if call.body != wantBody {
		t.Fatalf("expected body %q, got %q", wantBody, call.body)
	}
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

func (f *fakeNotificationService) ShouldSendNotification(
	_ context.Context,
	userID uuid.UUID,
	_ string,
) (bool, error) {
	if allowed, ok := f.allowed[userID]; ok {
		return allowed, nil
	}
	return true, nil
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
