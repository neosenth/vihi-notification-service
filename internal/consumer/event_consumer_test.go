package consumer

import (
	"context"
	"encoding/json"
	"testing"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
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

func TestFanOutNewJobPostingPushHonorsEligibleFollowers(t *testing.T) {
	posterID := uuid.New()
	eligibleFollowerID := uuid.New()
	disabledFollowerID := uuid.New()
	jobID := uuid.New()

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

	err := consumer.fanOutNewJobPostingPush(
		context.Background(),
		posterID,
		jobID,
		jobEventPayload{
			JobID:    jobID.String(),
			PosterID: posterID.String(),
			JobTitle: "Fence repair",
		},
		map[string]string{
			"job_id":   jobID.String(),
			"event_id": "job-created-1",
		},
	)
	if err != nil {
		t.Fatalf("fanOutNewJobPostingPush returned error: %v", err)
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
	if notifier.calls[0].notifType != models.NotificationTypeNewJobPosting {
		t.Fatalf("expected notif type %q, got %q", models.NotificationTypeNewJobPosting, notifier.calls[0].notifType)
	}
	if notifier.calls[0].data["actor_display_name"] != "Poster Person" {
		t.Fatalf("expected actor display name to be populated, got %q", notifier.calls[0].data["actor_display_name"])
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

func (f *fakeNotificationService) PatchNotificationData(
	context.Context,
	uuid.UUID,
	string,
	*uuid.UUID,
	*uuid.UUID,
	map[string]string,
) error {
	return nil
}

func (f *fakeNotificationService) BulkPatchNotificationData(
	context.Context,
	uuid.UUID,
	string,
	uuid.UUID,
	map[string]string,
) error {
	return nil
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
