package consumer

import (
	"encoding/json"
	"testing"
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
