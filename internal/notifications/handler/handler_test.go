package handler

import (
	"database/sql"
	"testing"

	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
)

func TestNavigationTargetToProtoDoesNotLeakTargetIDAcrossFields(t *testing.T) {
	contentID := uuid.New()
	item := basemodels.NotificationFeedItem{
		Type:       basemodels.NotificationTypeLike,
		TargetType: validNullString("video"),
		TargetID:   basemodels.NullUUID{UUID: contentID, Valid: true},
	}

	target := navigationTargetToProto(item, map[string]string{}, nil)
	if target == nil {
		t.Fatal("expected navigation target")
	}
	if got := target.GetContentId(); got != contentID.String() {
		t.Fatalf("expected content id %q, got %q", contentID.String(), got)
	}
	if got := target.GetConversationId(); got != "" {
		t.Fatalf("expected empty conversation id, got %q", got)
	}
	if got := target.GetGigId(); got != "" {
		t.Fatalf("expected empty gig id, got %q", got)
	}
	if got := target.GetQuoteId(); got != "" {
		t.Fatalf("expected empty quote id, got %q", got)
	}
}

func validNullString(value string) basemodels.NullString {
	return basemodels.NullString{
		NullString: sql.NullString{
			String: value,
			Valid:  true,
		},
	}
}
