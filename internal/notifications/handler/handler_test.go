package handler

import (
	"database/sql"
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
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

func TestQuoteCardToProtoDoesNotInventDefaultCurrency(t *testing.T) {
	item := basemodels.NotificationFeedItem{
		Type: basemodels.NotificationTypeNewQuote,
	}

	card := quoteCardToProto(item, map[string]string{
		"quote_id": "quote-1",
		"gig_id":   "gig-1",
		"amount":   "150000",
	},)
	if card == nil {
		t.Fatal("expected quote card")
	}
	if got := card.GetCurrency(); got != "" {
		t.Fatalf("expected empty currency when metadata is missing it, got %q", got)
	}
	if got := card.GetPrice(); got != 150000 {
		t.Fatalf("expected price to be preserved, got %d", got)
	}
}

func TestQuoteCardToProtoPreservesCanonicalCurrencyAndBadges(t *testing.T) {
	item := basemodels.NotificationFeedItem{
		Type: basemodels.NotificationTypeQuoteAccepted,
	}

	card := quoteCardToProto(item, map[string]string{
		"quote_id":      "quote-2",
		"gig_id":        "gig-2",
		"amount":        "9900",
		"currency":      "USD",
		"best_match":    "true",
		"highly_rated":  "true",
	},)
	if card == nil {
		t.Fatal("expected quote card")
	}
	if got := card.GetCurrency(); got != "USD" {
		t.Fatalf("expected canonical currency USD, got %q", got)
	}
	if len(card.GetBadges()) != 2 {
		t.Fatalf("expected 2 badges, got %d", len(card.GetBadges()))
	}
	if card.GetBadges()[0] != gigv1.QuoteBadge_QUOTE_BADGE_BEST_MATCH {
		t.Fatalf("expected first badge to be best match, got %v", card.GetBadges()[0])
	}
	if card.GetBadges()[1] != gigv1.QuoteBadge_QUOTE_BADGE_HIGHLY_RATED {
		t.Fatalf("expected second badge to be highly rated, got %v", card.GetBadges()[1])
	}
}
