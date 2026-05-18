package i18n

import "testing"

func TestTranslatePushNotification_UsesSemanticSocialCopy(t *testing.T) {
	title, body := TranslatePushNotification(
		"en",
		"like",
		PushCopyInput{
			FallbackTitle:        "ViHi",
			FallbackBody:         "Liked your video",
			MessageKey:           "social_like",
			ActorOne:             "Anuj",
			ActorTwo:             "Harsh",
			GroupedCount:         3,
			AdditionalActorCount: 5,
		},
		map[string]string{},
	)

	if title != "ViHi" {
		t.Fatalf("expected neutral title, got %q", title)
	}
	if body != "Anuj, Harsh and 5 others liked your video" {
		t.Fatalf("unexpected body: %q", body)
	}
}

func TestTranslatePushNotification_LocalizesQuoteAlertInHindi(t *testing.T) {
	title, body := TranslatePushNotification(
		"hi",
		"new_quote",
		PushCopyInput{
			FallbackTitle: "Quote alert",
			FallbackBody:  "Moreca sent a quote.",
			MessageKey:    "quote_received",
			ActorOne:      "Moreca",
		},
		map[string]string{},
	)

	if title == "" {
		t.Fatal("expected non-empty title")
	}
	if title != "कोट अलर्ट" {
		t.Fatalf("unexpected title: %q", title)
	}
	if body != "Moreca ने एक कोट भेजा।" {
		t.Fatalf("expected localized semantic body, got %q", body)
	}
}

func TestTranslatePushNotification_UsesLocalizedGenericBodyWhenActorMissing(t *testing.T) {
	title, body := TranslatePushNotification(
		"hi",
		"comment",
		PushCopyInput{
			FallbackTitle: "ViHi",
			FallbackBody:  "Commented on your video",
			MessageKey:    "social_comment",
		},
		map[string]string{},
	)

	if title != "ViHi" {
		t.Fatalf("unexpected title: %q", title)
	}
	if body != "आपके वीडियो पर नई टिप्पणी आई है" {
		t.Fatalf("expected localized generic body, got %q", body)
	}
}

func TestTranslatePushNotification_UsesMeaningfulSmartMessageTitleAndBody(t *testing.T) {
	title, body := TranslatePushNotification(
		"en",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "New update from Aman",
			FallbackBody:  "Aman hired you.",
		},
		map[string]string{},
	)

	if title != "Gig update" {
		t.Fatalf("expected smart-message title to be localized to gig update, got %q", title)
	}
	if body != "Aman hired you." {
		t.Fatalf("expected smart-message body to preserve meaningful copy, got %q", body)
	}
}

func TestTranslatePushNotification_UsesVerificationCopy(t *testing.T) {
	title, body := TranslatePushNotification(
		"en",
		"selfie_verification",
		PushCopyInput{
			FallbackTitle: "Identity verification",
			FallbackBody:  "Open identity verification.",
			MessageKey:    "identity_verification",
			Metadata: map[string]string{
				"push_title": "Congratulations, your selfie is verified",
				"push_body":  "You can now quote on gigs safely.",
			},
		},
		map[string]string{},
	)

	if title != "Congratulations, your selfie is verified" {
		t.Fatalf("expected selfie verification title, got %q", title)
	}
	if body != "You can now quote on gigs safely." {
		t.Fatalf("expected selfie verification body, got %q", body)
	}
}
