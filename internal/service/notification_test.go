package service

import (
	"strings"
	"testing"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
)

func TestNormalizeNotificationData_CanonicalKeys(t *testing.T) {
	in := map[string]string{
		"sender_display_name": "Alice Doe",
		"sender_username":     "alice",
		"sender_avatar_url":   "https://cdn.example.com/avatar.png",
		"thumbnail":           "https://cdn.example.com/thumb.png",
		"content":             "hello there",
	}
	out := normalizeNotificationData(in, "message", "message", uuid.Nil)
	if out["actor_display_name"] != "Alice" {
		t.Fatalf("unexpected actor_display_name: %q", out["actor_display_name"])
	}
	if out["actor_username"] != "alice" {
		t.Fatalf("unexpected actor_username: %q", out["actor_username"])
	}
	if out["actor_avatar_url"] != "https://cdn.example.com/avatar.png" {
		t.Fatalf("unexpected actor_avatar_url: %q", out["actor_avatar_url"])
	}
	if out["thumbnail_url"] != "https://cdn.example.com/thumb.png" {
		t.Fatalf("unexpected thumbnail_url: %q", out["thumbnail_url"])
	}
	if out["message_preview"] != "hello there" {
		t.Fatalf("unexpected message_preview: %q", out["message_preview"])
	}
}

func TestNormalizeNotificationData_BackfillsConversationIDFromChatDeepLink(t *testing.T) {
	in := map[string]string{
		"action_deep_link": "vihi://chat/conv-123",
	}
	out := normalizeNotificationData(in, "message", "message", uuid.Nil)
	if out["conversation_id"] != "conv-123" {
		t.Fatalf("unexpected conversation_id: %q", out["conversation_id"])
	}
}

func TestActorPreviewFromNotification_UsesSenderFallbacks(t *testing.T) {
	notif := &models.Notification{
		ID:     uuid.New(),
		UserID: uuid.New(),
	}
	preview := actorPreviewFromNotification(notif, map[string]string{
		"sender_id":           "sender-1",
		"sender_username":     "anuj.upadhyay",
		"sender_display_name": "Anuj Upadhyay",
		"sender_avatar_url":   "https://cdn.example.com/avatar.png",
	})
	if preview == nil {
		t.Fatal("expected actor preview")
	}
	if preview.UserID != "sender-1" {
		t.Fatalf("unexpected user id: %q", preview.UserID)
	}
	if preview.DisplayName != "Anuj" {
		t.Fatalf("unexpected display name: %q", preview.DisplayName)
	}
	if preview.AvatarURL != "https://cdn.example.com/avatar.png" {
		t.Fatalf("unexpected avatar url: %q", preview.AvatarURL)
	}
}

func TestSanitizeFeedSnippet_DoesNotInjectEllipses(t *testing.T) {
	body := strings.Repeat("great notification copy ", 15)
	snippet := sanitizeFeedSnippet(body)
	if snippet == "" {
		t.Fatal("expected sanitized snippet")
	}
	if strings.Contains(snippet, "...") {
		t.Fatalf("expected full snippet without ellipses, got %q", snippet)
	}
}


func TestSelfieVerificationFeedUsesSpecificCopy(t *testing.T) {
	title := "Congratulations, your selfie is verified"
	body := "Your identity check is done — one step closer to going live as a pro."
	metadata := map[string]string{
		"push_title": title,
		"push_body":  body,
	}

	if got := feedHeadline(models.NotificationTypeSelfieVerification, metadata, "Identity verification"); got != title {
		t.Fatalf("expected specific selfie headline, got %q", got)
	}
	snippet := feedSnippet(models.NotificationTypeSelfieVerification, body, 1)
	if !snippet.Valid || snippet.String != body {
		t.Fatalf("expected selfie body snippet, got valid=%v value=%q", snippet.Valid, snippet.String)
	}

	item := &models.NotificationFeedItem{
		MessageKey: "identity_verification",
		Metadata:   mustMarshalNotificationData(metadata),
	}
	if got := fallbackBodyForFeedItem(item); got != body {
		t.Fatalf("expected selfie push body fallback, got %q", got)
	}
}

func TestProviderDecisionFeedCarriesPushCopy(t *testing.T) {
	// Regression: provider_approved/rejected had no feed-projection case, so
	// the push went out with an empty headline/body ("empty notification").
	title := "You're approved! 🎉"
	body := "Your provider application was approved. Switch to pro mode to get started."
	metadata := map[string]string{
		"push_title": title,
		"push_body":  body,
	}

	for _, notifType := range []string{
		models.NotificationTypeProviderApproved,
		models.NotificationTypeProviderRejected,
	} {
		if got := feedHeadline(notifType, metadata, "Application update"); got != title {
			t.Fatalf("%s: expected push_title headline, got %q", notifType, got)
		}
		snippet := feedSnippet(notifType, body, 1)
		if !snippet.Valid || snippet.String != body {
			t.Fatalf("%s: expected body snippet, got valid=%v value=%q", notifType, snippet.Valid, snippet.String)
		}
		if got := feedMessageKey(notifType); got != messageKeyVerification {
			t.Fatalf("%s: expected copy-through message key, got %q", notifType, got)
		}
	}
}

func TestGovernmentIDVerificationFeedUsesSpecificCopy(t *testing.T) {
	title := "Aadhaar verified"
	body := "You’re all set to offer services with a verified identity."
	metadata := map[string]string{
		"push_title": title,
		"push_body":  body,
	}

	if got := feedHeadline(models.NotificationTypeGovernmentIDVerification, metadata, "Identity verification"); got != title {
		t.Fatalf("expected specific government ID headline, got %q", got)
	}
	snippet := feedSnippet(models.NotificationTypeGovernmentIDVerification, body, 1)
	if !snippet.Valid || snippet.String != body {
		t.Fatalf("expected government ID body snippet, got valid=%v value=%q", snippet.Valid, snippet.String)
	}
}
