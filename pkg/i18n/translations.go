package i18n

import (
	"embed"
	"log"
	"strconv"
	"strings"

	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/locale"
	"github.com/BurntSushi/toml"
)

//go:embed locales/*.toml
var localeFS embed.FS

var bundle *i18n.Bundle

var supportedNotificationLocales = []string{
	"en",
	"bn",
	"gu",
	"hi",
	"kn",
	"ml",
	"mr",
	"or",
	"ta",
	"te",
}

var requiredNotificationMessageIDs = []string{
	"like.body",
	"follow.body",
	"video_ready.body",
	"milestone.body",
	"trending.body",
	"message.title",
	"smart_message.title",
	"new_quote.title",
	"quote_accepted.title",
	"quote_accepted.body",
	"quote_rejected.title",
	"quote_rejected.body",
	"hired.body",
	"service_completed.body",
	"service_cancelled.body",
	"quota_refunded.title",
	"quota_refunded.body",
	"notification.title.quote_alert",
	"notification.actors.two",
	"notification.actors.one_with_others",
	"notification.actors.two_with_others",
	"notification.body.like",
	"notification.body.like_generic",
	"notification.body.follow",
	"notification.body.follow_generic",
	"notification.body.comment",
	"notification.body.comment_with_snippet",
	"notification.body.comment_grouped",
	"notification.body.comment_generic",
	"notification.body.comment_generic_with_snippet",
	"notification.body.mention",
	"notification.body.mention_with_snippet",
	"notification.body.mention_grouped",
	"notification.body.mention_generic",
	"notification.body.mention_generic_with_snippet",
	"notification.body.reply",
	"notification.body.reply_with_snippet",
	"notification.body.reply_grouped",
	"notification.body.reply_generic",
	"notification.body.reply_generic_with_snippet",
	"notification.body.quote_received",
	"notification.body.quote_received_generic",
	"notification.body.quote_outcome_accepted",
	"notification.body.quote_outcome_rejected",
	"notification.body.quote_quota_refunded",
	"notification.body.video_ready",
	"notification.body.milestone",
	"notification.body.milestone_default",
	"notification.body.trending",
	"notification.body.trending_generic",
	"workflow.body.quote_accepted_actor_amount",
	"workflow.body.quote_accepted_actor",
	"workflow.body.quote_accepted_amount",
	"workflow.body.quote_accepted",
	"workflow.body.hired_actor_amount",
	"workflow.body.hired_actor",
	"workflow.body.hired_amount",
	"workflow.body.hired",
	"workflow.body.start_requested_actor",
	"workflow.body.start_requested",
	"workflow.body.start_approved_actor_amount",
	"workflow.body.start_approved_actor",
	"workflow.body.start_approved_amount",
	"workflow.body.start_approved",
	"workflow.body.work_finished_actor",
	"workflow.body.work_finished",
	"workflow.body.completed_actor",
	"workflow.body.completed",
	"workflow.body.cancelled_actor",
	"workflow.body.cancelled",
	"workflow.body.cancellation_requested_actor",
	"workflow.body.cancellation_requested",
	"workflow.body.superseded_actor_amount",
	"workflow.body.superseded_actor",
	"workflow.body.superseded_amount",
	"workflow.body.superseded",
	"workflow.body.not_paid_actor",
	"workflow.body.not_paid",
	"workflow.body.work_started_actor",
	"workflow.body.work_started",
	"workflow.body.start_reminder_actor",
	"workflow.body.start_reminder",
	"workflow.body.price_proposed_actor",
	"workflow.body.price_proposed",
	"workflow.body.price_accepted_actor",
	"workflow.body.price_accepted",
	"workflow.body.price_declined_actor",
	"workflow.body.price_declined",
	"workflow.body.price_sentence",
}

type PushCopyInput struct {
	FallbackTitle        string
	FallbackBody         string
	MessageKey           string
	Headline             string
	ActorOne             string
	ActorTwo             string
	AdditionalActorCount int
	GroupedCount         int
	Snippet              string
	Metadata             map[string]string
}

func init() {
	bundle = i18n.NewBundle(language.English)
	bundle.RegisterUnmarshalFunc("toml", toml.Unmarshal)

	entries, err := localeFS.ReadDir("locales")
	if err != nil {
		log.Fatalf("[i18n] failed to read locales dir: %v", err)
	}
	for _, e := range entries {
		if _, err := bundle.LoadMessageFileFS(localeFS, "locales/"+e.Name()); err != nil {
			log.Printf("[i18n] failed to load %s: %v", e.Name(), err)
		}
	}
	validateRequiredNotificationTranslations()
}

// localizer returns a go-i18n Localizer for the given locale tag.
// Supported locales are normalized to their language code and validated at startup.
func localizer(locale string) *i18n.Localizer {
	return i18n.NewLocalizer(bundle, normalizeNotificationLocale(locale))
}

// t looks up a message and returns the translated string, falling back to the fallback value.
func t(lz *i18n.Localizer, msgID string, tplData any, fallback string) string {
	cfg := &i18n.LocalizeConfig{MessageID: msgID, DefaultMessage: &i18n.Message{ID: msgID, Other: fallback}}
	if tplData != nil {
		cfg.TemplateData = tplData
	}
	s, err := lz.Localize(cfg)
	if err != nil || s == "" {
		return fallback
	}
	return s
}

func strictT(lz *i18n.Localizer, msgID string, tplData any) string {
	cfg := &i18n.LocalizeConfig{MessageID: msgID}
	if tplData != nil {
		cfg.TemplateData = tplData
	}
	s, err := lz.Localize(cfg)
	if err != nil || strings.TrimSpace(s) == "" {
		log.Panicf("[i18n] missing required translation for %s", msgID)
	}
	return s
}

func normalizeNotificationLocale(locale string) string {
	loc := locale2Base(locale)
	for _, supported := range supportedNotificationLocales {
		if loc == supported {
			return loc
		}
	}
	return "en"
}

func locale2Base(value string) string {
	return locale.BaseLanguage(value)
}

func validateRequiredNotificationTranslations() {
	templateData := map[string]any{
		"Actor":       "Ava",
		"ActorPhrase": "Ava",
		"Snippet":     "snippet",
		"Value":       "10",
		"First":       "Ava",
		"Second":      "Maya",
		"Count":       "5",
		"Amount":      "₹10",
	}
	for _, locale := range supportedNotificationLocales {
		lz := localizer(locale)
		for _, msgID := range requiredNotificationMessageIDs {
			cfg := &i18n.LocalizeConfig{
				MessageID:    msgID,
				TemplateData: templateData,
			}
			value, err := lz.Localize(cfg)
			if err != nil || strings.TrimSpace(value) == "" {
				log.Fatalf(
					"[i18n] missing required notification translation locale=%s message_id=%s err=%v",
					locale,
					msgID,
					err,
				)
			}
		}
	}
}

// actorFromData extracts the best available actor display string from FCM data.
func actorFromData(data map[string]string) string {
	for _, k := range []string{"actor_display_name", "actor_username", "sender_display_name", "sender_username"} {
		if v := data[k]; v != "" {
			return notificationDisplayName(v)
		}
	}
	return ""
}

func notificationDisplayName(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return ""
	}
	parts := strings.Fields(trimmed)
	if len(parts) == 0 {
		return ""
	}
	return parts[0]
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// TranslatePushNotification returns a localized (title, body) pair for FCM.
// It uses semantic message keys for known notification types and panics if a
// required translation is missing at runtime after startup validation.
// Unknown types still fall back to the provided title/body unchanged.
func TranslatePushNotification(locale, notifType string, input PushCopyInput, data map[string]string) (string, string) {
	lz := localizer(locale)
	actor := actorFromData(data)
	neutralTitle := strings.TrimSpace(input.FallbackTitle)
	if neutralTitle == "" {
		neutralTitle = "ViHi"
	}
	fallbackBody := strings.TrimSpace(input.FallbackBody)

	actorOne := strings.TrimSpace(input.ActorOne)
	if actorOne == "" {
		actorOne = actor
	}
	actorPhrase := localizedActorPhrase(
		lz,
		actorOne,
		strings.TrimSpace(input.ActorTwo),
		input.AdditionalActorCount,
		input.GroupedCount,
	)

	switch strings.TrimSpace(input.MessageKey) {
	case "social_like":
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.like_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.like", map[string]any{"ActorPhrase": actorPhrase})
	case "follow_received":
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.follow_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.follow", map[string]any{"ActorPhrase": actorPhrase})
	case "social_comment":
		if input.GroupedCount > 1 {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(lz, "notification.body.comment_generic", nil)
			}
			return neutralTitle, strictT(lz, "notification.body.comment_grouped", map[string]any{"ActorPhrase": actorPhrase})
		}
		if snippet := strings.TrimSpace(input.Snippet); snippet != "" {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(
					lz,
					"notification.body.comment_generic_with_snippet",
					map[string]any{"Snippet": snippet},
				)
			}
			return neutralTitle, strictT(
				lz,
				"notification.body.comment_with_snippet",
				map[string]any{"ActorPhrase": actorPhrase, "Snippet": snippet},
			)
		}
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.comment_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.comment", map[string]any{"ActorPhrase": actorPhrase})
	case "social_mention":
		if input.GroupedCount > 1 {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(lz, "notification.body.mention_generic", nil)
			}
			return neutralTitle, strictT(lz, "notification.body.mention_grouped", map[string]any{"ActorPhrase": actorPhrase})
		}
		if snippet := strings.TrimSpace(input.Snippet); snippet != "" {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(
					lz,
					"notification.body.mention_generic_with_snippet",
					map[string]any{"Snippet": snippet},
				)
			}
			return neutralTitle, strictT(
				lz,
				"notification.body.mention_with_snippet",
				map[string]any{"ActorPhrase": actorPhrase, "Snippet": snippet},
			)
		}
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.mention_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.mention", map[string]any{"ActorPhrase": actorPhrase})
	case "social_reply":
		if input.GroupedCount > 1 {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(lz, "notification.body.reply_generic", nil)
			}
			return neutralTitle, strictT(lz, "notification.body.reply_grouped", map[string]any{"ActorPhrase": actorPhrase})
		}
		if snippet := strings.TrimSpace(input.Snippet); snippet != "" {
			if strings.TrimSpace(actorPhrase) == "" {
				return neutralTitle, strictT(
					lz,
					"notification.body.reply_generic_with_snippet",
					map[string]any{"Snippet": snippet},
				)
			}
			return neutralTitle, strictT(
				lz,
				"notification.body.reply_with_snippet",
				map[string]any{"ActorPhrase": actorPhrase, "Snippet": snippet},
			)
		}
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.reply_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.reply", map[string]any{"ActorPhrase": actorPhrase})
	case "quote_received":
		if strings.TrimSpace(actorPhrase) == "" {
			return strictT(lz, "notification.title.quote_alert", nil), strictT(
				lz,
				"notification.body.quote_received_generic",
				nil,
			)
		}
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_received",
			map[string]any{"ActorPhrase": actorPhrase},
		)
	case "quote_outcome":
		title := strictT(lz, "notification.title.quote_alert", nil)
		if strings.TrimSpace(input.Metadata["quote_status"]) == "accepted" {
			return title, strictT(
				lz,
				"notification.body.quote_outcome_accepted",
				nil,
			)
		}
		return title, strictT(
			lz,
			"notification.body.quote_outcome_rejected",
			nil,
		)
	case "quote_quota_refunded":
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_quota_refunded",
			nil,
		)
	case "video_ready":
		return neutralTitle, strictT(lz, "notification.body.video_ready", nil)
	case "milestone":
		if value := strings.TrimSpace(input.Metadata["milestone_value"]); value != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.milestone",
				map[string]any{"Value": value},
			)
		}
		return neutralTitle, strictT(
			lz,
			"notification.body.milestone_default",
			nil,
		)
	case "social_trending":
		if strings.TrimSpace(actorPhrase) == "" {
			return neutralTitle, strictT(lz, "notification.body.trending_generic", nil)
		}
		return neutralTitle, strictT(lz, "notification.body.trending", map[string]any{"ActorPhrase": actorPhrase})
	case "identity_verification":
		title := firstNonEmpty(input.Metadata["push_title"], neutralTitle)
		body := firstNonEmpty(input.Metadata["push_body"], input.Metadata["body_fallback"], fallbackBody)
		return title, body
	}

	// Helper to resolve a title message, optionally using an _actor variant.
	resolveTitle := func(base string) string {
		if actor != "" {
			s := t(lz, base+"_actor", map[string]any{"Actor": actor}, "")
			if s != "" {
				return s
			}
		}
		return t(lz, base, nil, neutralTitle)
	}

	// Helper to resolve a body message, optionally using an _actor variant.
	resolveBody := func(base string) string {
		if actor != "" {
			s := t(lz, base+"_actor", map[string]any{"Actor": actor}, "")
			if s != "" {
				return s
			}
		}
		return t(lz, base, nil, fallbackBody)
	}

	switch notifType {
	case "like":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.like",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.like_generic", nil)
	case "comment":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.comment",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.comment_generic", nil)
	case "follow":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.follow",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.follow_generic", nil)
	case "mention":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.mention",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.mention_generic", nil)
	case "reply":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.reply",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.reply_generic", nil)
	case "video_ready":
		return neutralTitle, strictT(lz, "notification.body.video_ready", nil)
	case "milestone":
		if milestoneVal := strings.TrimSpace(data["milestone_value"]); milestoneVal != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.milestone",
				map[string]any{"Value": milestoneVal},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.milestone_default", nil)
	case "trending":
		if actor != "" {
			return neutralTitle, strictT(
				lz,
				"notification.body.trending",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return neutralTitle, strictT(lz, "notification.body.trending_generic", nil)
	case "message":
		return resolveTitle("message.title"), fallbackBody
	case "smart_message":
		if title, body, ok := translateWorkflowPush(lz, actor, fallbackBody, data); ok {
			return title, body
		}
		return t(lz, "smart_message.title", nil, neutralTitle), fallbackBody
	case "new_quote":
		if actor != "" {
			return strictT(lz, "notification.title.quote_alert", nil), strictT(
				lz,
				"notification.body.quote_received",
				map[string]any{"ActorPhrase": actor},
			)
		}
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_received_generic",
			nil,
		)
	case "quote_accepted":
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_outcome_accepted",
			nil,
		)
	case "quote_rejected":
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_outcome_rejected",
			nil,
		)
	case "hired":
		return neutralTitle, resolveBody("hired.body")
	case "service_completed":
		return neutralTitle, t(lz, "service_completed.body", nil, fallbackBody)
	case "service_cancelled":
		return neutralTitle, t(lz, "service_cancelled.body", nil, fallbackBody)
	case "quota_refunded":
		return strictT(lz, "notification.title.quote_alert", nil), strictT(
			lz,
			"notification.body.quote_quota_refunded",
			nil,
		)
	}

	// Unknown type: return fallbacks unchanged.
	return neutralTitle, fallbackBody
}

// workflowPushStateKey maps a workflow state from FCM data to a semantic
// message key segment. Returns "" when the state is missing or unknown.
func workflowPushStateKey(raw string) string {
	state := strings.ToLower(strings.TrimSpace(raw))
	// The service prefix is "service_workflow_state_"; the legacy
	// "gig_workflow_state_" prefix is still accepted for inbound producers
	// that have not migrated.
	state = strings.TrimPrefix(state, "service_workflow_state_")
	state = strings.TrimPrefix(state, "gig_workflow_state_")
	switch state {
	case "awaiting_hire":
		return "quote_accepted"
	case "awaiting_pro_start":
		return "hired"
	case "awaiting_start_approval":
		return "start_requested"
	case "in_progress":
		return "start_approved"
	case "completion_requested":
		return "work_finished"
	case "completed":
		return "completed"
	case "cancelled_by_client", "cancelled_by_pro":
		return "cancelled"
	case "cancellation_requested_by_client", "cancellation_requested_by_pro":
		return "cancellation_requested"
	case "superseded":
		return "superseded"
	default:
		return ""
	}
}

// workflowBodyHasInlineAmount reports whether the state's body sentence embeds
// the amount inline instead of appending the shared price sentence.
func workflowBodyHasInlineAmount(stateKey string) bool {
	switch stateKey {
	case "quote_accepted", "hired", "start_approved", "superseded":
		return true
	}
	return false
}

// translateWorkflowPush builds a localized push for service workflow chat events.
// The service title leads the notification when available. It returns ok=false
// when the workflow state is missing or unknown so the caller falls back to
// the legacy English copy composed by the consumer.
func translateWorkflowPush(
	lz *i18n.Localizer,
	actor string,
	fallbackBody string,
	data map[string]string,
) (string, string, bool) {
	if data == nil {
		return "", "", false
	}
	stateKey := workflowPushStateKey(data["workflow_state"])
	switch strings.TrimSpace(data["workflow_event_type"]) {
	case "workflow.not_paid_reported":
		stateKey = "not_paid"
	case "workflow.work_started":
		stateKey = "work_started"
	case "workflow.start_reminder":
		stateKey = "start_reminder"
	case "workflow.price_proposed":
		stateKey = "price_proposed"
	case "workflow.price_accepted":
		stateKey = "price_accepted"
	case "workflow.price_declined":
		stateKey = "price_declined"
	}
	if stateKey == "" {
		return "", "", false
	}
	title := strings.TrimSpace(data["service_title"])
	if title == "" {
		title = t(lz, "smart_message.title", nil, "Service update")
	}
	amount := strings.TrimSpace(data["amount_label"])
	actor = strings.TrimSpace(actor)

	base := "workflow.body." + stateKey
	var body string
	if workflowBodyHasInlineAmount(stateKey) {
		switch {
		case actor != "" && amount != "":
			body = strictT(lz, base+"_actor_amount", map[string]any{"Actor": actor, "Amount": amount})
		case actor != "":
			body = strictT(lz, base+"_actor", map[string]any{"Actor": actor})
		case amount != "":
			body = strictT(lz, base+"_amount", map[string]any{"Amount": amount})
		default:
			body = strictT(lz, base, nil)
		}
	} else {
		if actor != "" {
			body = strictT(lz, base+"_actor", map[string]any{"Actor": actor})
		} else {
			body = strictT(lz, base, nil)
		}
		if amount != "" {
			body += strictT(lz, "workflow.body.price_sentence", map[string]any{"Amount": amount})
		}
	}
	if strings.TrimSpace(body) == "" {
		return title, fallbackBody, true
	}
	return title, body, true
}

func localizedActorPhrase(
	lz *i18n.Localizer,
	actorOne string,
	actorTwo string,
	additionalActorCount int,
	groupedCount int,
) string {
	actorOne = strings.TrimSpace(actorOne)
	actorTwo = strings.TrimSpace(actorTwo)
	if actorOne == "" {
		return ""
	}
	if groupedCount <= 1 && actorTwo == "" && additionalActorCount <= 0 {
		return actorOne
	}
	switch {
	case actorTwo != "" && additionalActorCount > 0:
		return strictT(
			lz,
			"notification.actors.two_with_others",
			map[string]any{
				"First":  actorOne,
				"Second": actorTwo,
				"Count":  strconv.Itoa(additionalActorCount),
			},
		)
	case actorTwo != "":
		return strictT(
			lz,
			"notification.actors.two",
			map[string]any{"First": actorOne, "Second": actorTwo},
		)
	case additionalActorCount > 0:
		return strictT(
			lz,
			"notification.actors.one_with_others",
			map[string]any{"First": actorOne, "Count": strconv.Itoa(additionalActorCount)},
		)
	default:
		return actorOne
	}
}
