package consumer

import "testing"

func TestActorNameFromFields(t *testing.T) {
	if got := actorNameFromFields("Display Name", "username"); got != "Display Name" {
		t.Fatalf("expected display name, got %q", got)
	}
	if got := actorNameFromFields("", "username"); got != "username" {
		t.Fatalf("expected username fallback, got %q", got)
	}
	if got := actorNameFromFields("", ""); got != "A user" {
		t.Fatalf("expected default fallback, got %q", got)
	}
}
