package consumer

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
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

func TestFormatNotificationAmountUsesCurrencyScale(t *testing.T) {
	tests := []struct {
		name     string
		amount   int64
		currency string
		want     string
	}{
		{name: "inr minor units", amount: 1000, currency: "INR", want: "Rs. 10"},
		{name: "usd trims trailing cents", amount: 1050, currency: "usd", want: "$10.5"},
		{name: "jpy zero decimal currency", amount: 1500, currency: "JPY", want: "¥1,500"},
		{name: "valid fallback code", amount: 123456, currency: "AUD", want: "AUD 1,234.56"},
		{name: "invalid currency keeps raw value", amount: 123456, currency: "ZZZ", want: "ZZZ 123,456"},
		{name: "missing currency keeps raw value", amount: 123456, currency: "", want: "123,456"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatNotificationAmount(tt.amount, tt.currency); got != tt.want {
				t.Fatalf("formatNotificationAmount(%d, %q) = %q, want %q", tt.amount, tt.currency, got, tt.want)
			}
		})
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
	clientID := uuid.New()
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
			0: {clientID, eligibleFollowerID, disabledFollowerID},
		},
		summary: &userclient.UserSummary{
			ID:          clientID,
			Username:    "client",
			DisplayName: "Client Person",
			AvatarURL:   "https://cdn.example.com/client.png",
		},
	}
	consumer := &EventConsumer{
		notifService: notifier,
		userClient:   users,
	}

	err := consumer.fanOutNewGigPostingPush(
		context.Background(),
		clientID,
		gigID,
		gigEventPayload{
			GigID:    gigID.String(),
			ClientID: clientID.String(),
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
	if notifier.calls[0].data["actor_display_name"] != "Client" {
		t.Fatalf("expected actor display name to be populated, got %q", notifier.calls[0].data["actor_display_name"])
	}
}

func TestHandleGigEventQuotePlacedUsesClientID(t *testing.T) {
	clientID := uuid.New()
	quoterID := uuid.New()
	gigID := uuid.New()
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
	}

	payload, err := json.Marshal(gigEventPayload{
		Event:          gigEventQuotePlaced,
		EventID:        "gig-quote-placed-1",
		GigID:          gigID.String(),
		QuoteID:        uuid.NewString(),
		ClientID:       clientID.String(),
		QuoterID:       quoterID.String(),
		ActorUsername:  "aman",
		ActorAvatarURL: "https://cdn.example.com/aman.png",
		GigTitle:       "Fence repair",
		Amount:         1000,
		Currency:       "INR",
	})
	if err != nil {
		t.Fatalf("marshal gig payload: %v", err)
	}

	if err := consumer.handleGigEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleGigEvent returned error: %v", err)
	}

	notifier := consumer.notifService.(*fakeNotificationService)
	if len(notifier.calls) != 1 {
		t.Fatalf("expected one notification call, got %d", len(notifier.calls))
	}
	if notifier.calls[0].userID != clientID {
		t.Fatalf("expected client notification recipient %s, got %s", clientID, notifier.calls[0].userID)
	}
	if notifier.calls[0].notifType != models.NotificationTypeNewQuote {
		t.Fatalf("expected notif type %q, got %q", models.NotificationTypeNewQuote, notifier.calls[0].notifType)
	}
	if notifier.calls[0].body != "aman sent a quote for Rs. 10." {
		t.Fatalf("expected amount-aware quote body, got %q", notifier.calls[0].body)
	}
	if notifier.calls[0].data["amount"] != "1000" || notifier.calls[0].data["currency"] != "INR" {
		t.Fatalf("expected amount/currency metadata, got amount=%q currency=%q", notifier.calls[0].data["amount"], notifier.calls[0].data["currency"])
	}
}

func TestHandleGigEventHiredCompletedAndCancelledUsePriceAwareCopy(t *testing.T) {
	clientID := uuid.New()
	proID := uuid.New()
	gigID := uuid.New()
	quoteID := uuid.New()
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
	}

	events := []gigEventPayload{
		{
			Event:         gigEventHired,
			EventID:       "gig-hired-1",
			GigID:         gigID.String(),
			QuoteID:       quoteID.String(),
			ClientID:      clientID.String(),
			QuoterID:      proID.String(),
			ActorUsername: "client",
			Amount:        1000,
			Currency:      "INR",
		},
		{
			Event:         gigEventCompleted,
			EventID:       "gig-completed-1",
			GigID:         gigID.String(),
			QuoteID:       quoteID.String(),
			ClientID:      clientID.String(),
			QuoterID:      proID.String(),
			ActorUsername: "client",
			Amount:        1000,
			Currency:      "INR",
		},
		{
			Event:         gigEventCancelled,
			EventID:       "gig-cancelled-1",
			GigID:         gigID.String(),
			QuoteID:       quoteID.String(),
			ClientID:      clientID.String(),
			QuoterID:      proID.String(),
			ActorUsername: "client",
			Amount:        1000,
			Currency:      "INR",
		},
	}

	for _, event := range events {
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatalf("marshal gig payload: %v", err)
		}
		if err := consumer.handleGigEvent(context.Background(), payload); err != nil {
			t.Fatalf("handleGigEvent(%s) returned error: %v", event.Event, err)
		}
	}

	notifier := consumer.notifService.(*fakeNotificationService)
	if len(notifier.calls) != 3 {
		t.Fatalf("expected three notification calls, got %d", len(notifier.calls))
	}
	assertNotificationCall(t, notifier.calls[0], proID, models.NotificationTypeHired, "client hired you for Rs. 10.")
	assertNotificationCall(t, notifier.calls[1], proID, models.NotificationTypeGigCompleted, "client confirmed the gig is complete. Price: Rs. 10.")
	assertNotificationCall(t, notifier.calls[2], proID, models.NotificationTypeGigCancelled, "client cancelled this gig. Price: Rs. 10.")
}

func TestWorkflowNotificationStateMapsClientAndProStates(t *testing.T) {
	tests := map[string]string{
		"awaiting_pro_start":                               "pending",
		"GIG_WORKFLOW_STATE_AWAITING_PRO_START":            "pending",
		"cancelled_by_client":                              "cancelled",
		"GIG_WORKFLOW_STATE_CANCELLED_BY_PRO":              "cancelled",
		"cancellation_requested_by_client":                 "info",
		"GIG_WORKFLOW_STATE_CANCELLATION_REQUESTED_BY_PRO": "info",
	}

	for input, want := range tests {
		if got := workflowNotificationState(input); got != want {
			t.Fatalf("workflowNotificationState(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestHandleChatMessageEventCreatesWorkflowSmartNotification(t *testing.T) {
	consumer := &EventConsumer{
		notifService: &fakeNotificationService{},
	}
	recipientID := uuid.New()
	cardPayload, err := protojson.Marshal(&gigv1.WorkflowCard{
		WorkflowInstanceId: uuid.NewString(),
		ProjectionKey:      "workflow:wf-1:viewer:user:active",
		WorkflowState:      gigv1.GigWorkflowState_GIG_WORKFLOW_STATE_AWAITING_PRO_START,
		StateLabel:         "Hired",
		GigTitle:           "Laptop No Display Issue",
		Price:              1000,
		Currency:           "INR",
	})
	if err != nil {
		t.Fatalf("marshal workflow card: %v", err)
	}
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
			SenderDisplayName:  "Aman Kapoor",
			MessageType:        "MESSAGE_TYPE_WORKFLOW_EVENT",
			SmartCard:          string(cardPayload),
		}),
	})
	if err != nil {
		t.Fatalf("marshal cloud event: %v", err)
	}

	if err := consumer.handleChatMessageEvent(context.Background(), payload); err != nil {
		t.Fatalf("handleChatMessageEvent returned error: %v", err)
	}

	notifier := consumer.notifService.(*fakeNotificationService)
	if len(notifier.calls) != 1 {
		t.Fatalf("expected one smart-message notification, got %d", len(notifier.calls))
	}
	if notifier.calls[0].notifType != models.NotificationTypeSmartMessage {
		t.Fatalf("expected notif type %q, got %q", models.NotificationTypeSmartMessage, notifier.calls[0].notifType)
	}
	if notifier.calls[0].title != "Gig update" {
		t.Fatalf("expected title %q, got %q", "Gig update", notifier.calls[0].title)
	}
	if notifier.calls[0].body != "Aman hired you for Rs. 10. Request start when ready." {
		t.Fatalf("expected meaningful workflow body, got %q", notifier.calls[0].body)
	}
	if notifier.calls[0].data["workflow_state"] != "GIG_WORKFLOW_STATE_AWAITING_PRO_START" {
		t.Fatalf("expected workflow state metadata, got %q", notifier.calls[0].data["workflow_state"])
	}
	if notifier.calls[0].data["amount"] != "1000" {
		t.Fatalf("expected amount metadata, got %q", notifier.calls[0].data["amount"])
	}
	if notifier.calls[0].data["currency"] != "INR" {
		t.Fatalf("expected currency metadata, got %q", notifier.calls[0].data["currency"])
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
