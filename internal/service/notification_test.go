package service

import (
	"testing"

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
	if out["actor_display_name"] != "Alice Doe" {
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
