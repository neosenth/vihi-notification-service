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

	if title != "Service update" {
		t.Fatalf("expected smart-message title to be localized to service update, got %q", title)
	}
	if body != "Aman hired you." {
		t.Fatalf("expected smart-message body to preserve meaningful copy, got %q", body)
	}
}

func TestTranslatePushNotification_LocalizesWorkflowPushWithServiceTitle(t *testing.T) {
	title, body := TranslatePushNotification(
		"en",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "Service update",
			FallbackBody:  "Aman hired you for ₹500. Request start when ready.",
		},
		map[string]string{
			"actor_display_name": "Aman Sharma",
			"workflow_state":     "SERVICE_WORKFLOW_STATE_AWAITING_PRO_START",
			"service_title":      "Fence repair",
			"amount_label":       "₹500",
		},
	)

	if title != "Fence repair" {
		t.Fatalf("expected service title to lead the notification, got %q", title)
	}
	if body != "Aman hired you for ₹500. Request start when ready." {
		t.Fatalf("unexpected workflow body: %q", body)
	}
}

func TestTranslatePushNotification_LocalizesWorkflowPushInHindi(t *testing.T) {
	title, body := TranslatePushNotification(
		"hi",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "Service update",
			FallbackBody:  "Aman says the work is finished. Price: ₹500.",
		},
		map[string]string{
			"actor_display_name": "Aman Sharma",
			"workflow_state":     "SERVICE_WORKFLOW_STATE_COMPLETION_REQUESTED",
			"service_title":      "Fence repair",
			"amount_label":       "₹500",
		},
	)

	if title != "Fence repair" {
		t.Fatalf("expected service title to lead the notification, got %q", title)
	}
	if body != "Aman का कहना है कि काम पूरा हो गया। कीमत: ₹500।" {
		t.Fatalf("unexpected localized workflow body: %q", body)
	}
}

func TestTranslatePushNotification_LocalizesWorkflowPushInOdia(t *testing.T) {
	title, body := TranslatePushNotification(
		"or-IN",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "Service update",
			FallbackBody:  "Your quote was accepted for ₹500.",
		},
		map[string]string{
			"workflow_state": "SERVICE_WORKFLOW_STATE_AWAITING_HIRE",
			"amount_label":   "₹500",
		},
	)

	if title != "ଗିଗ୍ ଅପଡେଟ୍" {
		t.Fatalf("expected localized generic title when service title missing, got %q", title)
	}
	if body != "ଆପଣଙ୍କ ₹500ର କ୍ୱୋଟ୍ ଗ୍ରହଣ ହେଲା।" {
		t.Fatalf("unexpected localized workflow body: %q", body)
	}
}

func TestTranslatePushNotification_AcceptsLegacyGigWorkflowStatePrefix(t *testing.T) {
	// Inbound producers that have not migrated may still send the legacy
	// "GIG_WORKFLOW_STATE_" prefix; it must keep resolving.
	_, body := TranslatePushNotification(
		"en",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "Service update",
			FallbackBody:  "Your quote was accepted for ₹500.",
		},
		map[string]string{
			"workflow_state": "GIG_WORKFLOW_STATE_AWAITING_HIRE",
			"amount_label":   "₹500",
		},
	)

	if body != "Your quote was accepted for ₹500." {
		t.Fatalf("unexpected workflow body for legacy prefix: %q", body)
	}
}

func TestTranslatePushNotification_FallsBackForUnknownWorkflowState(t *testing.T) {
	title, body := TranslatePushNotification(
		"en",
		"smart_message",
		PushCopyInput{
			FallbackTitle: "Service update",
			FallbackBody:  "Something new happened.",
		},
		map[string]string{
			"workflow_state": "SERVICE_WORKFLOW_STATE_SOMETHING_NEW",
			"service_title":  "Fence repair",
		},
	)

	if title != "Service update" {
		t.Fatalf("expected legacy title fallback, got %q", title)
	}
	if body != "Something new happened." {
		t.Fatalf("expected legacy body fallback, got %q", body)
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
