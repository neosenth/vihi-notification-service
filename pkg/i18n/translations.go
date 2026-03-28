package i18n

import (
	"embed"
	"log"
	"strings"

	"github.com/nicksnyder/go-i18n/v2/i18n"
	"golang.org/x/text/language"

	"github.com/BurntSushi/toml"
)

//go:embed locales/*.toml
var localeFS embed.FS

var bundle *i18n.Bundle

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
}

// localizer returns a go-i18n Localizer for the given locale tag, falling back to English.
func localizer(locale string) *i18n.Localizer {
	loc := strings.TrimSpace(locale)
	if loc == "" {
		loc = "en"
	}
	return i18n.NewLocalizer(bundle, loc, "en")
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

// actorFromData extracts the best available actor display string from FCM data.
func actorFromData(data map[string]string) string {
	for _, k := range []string{"actor_display_name", "actor_username", "sender_display_name", "sender_username"} {
		if v := data[k]; v != "" {
			return v
		}
	}
	return ""
}

// TranslatePushNotification returns a localized (title, body) pair for FCM.
// It uses the go-i18n bundle loaded from the TOML files in pkg/i18n/locales/.
// Falls back to the provided fallback strings if no translation is found.
func TranslatePushNotification(locale, notifType, fallbackTitle, fallbackBody string, data map[string]string) (string, string) {
	lz := localizer(locale)
	actor := actorFromData(data)

	// Helper to resolve a title message, optionally using an _actor variant.
	resolveTitle := func(base string) string {
		if actor != "" {
			s := t(lz, base+"_actor", map[string]any{"Actor": actor}, "")
			if s != "" {
				return s
			}
		}
		return t(lz, base, nil, fallbackTitle)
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
		return resolveTitle("like.title"), resolveBody("like.body")
	case "comment":
		return resolveTitle("comment.title"), fallbackBody
	case "follow":
		return t(lz, "follow.title", nil, fallbackTitle), resolveBody("follow.body")
	case "mention":
		return t(lz, "mention.title", nil, fallbackTitle), fallbackBody
	case "reply":
		return resolveTitle("reply.title"), fallbackBody
	case "video_ready":
		return t(lz, "video_ready.title", nil, fallbackTitle), t(lz, "video_ready.body", nil, fallbackBody)
	case "milestone":
		milestoneVal := data["milestone_value"]
		return t(lz, "milestone.title", nil, fallbackTitle),
			t(lz, "milestone.body", map[string]any{"Value": milestoneVal}, fallbackBody)
	case "trending":
		return t(lz, "trending.title", nil, fallbackTitle), resolveBody("trending.body")
	case "message":
		return resolveTitle("message.title"), fallbackBody
	case "smart_message":
		return t(lz, "smart_message.title", nil, fallbackTitle), fallbackBody
	case "new_quote":
		return t(lz, "new_quote.title", nil, fallbackTitle), resolveBody("new_quote.body")
	case "quote_accepted":
		return t(lz, "quote_accepted.title", nil, fallbackTitle), t(lz, "quote_accepted.body", nil, fallbackBody)
	case "quote_rejected":
		return t(lz, "quote_rejected.title", nil, fallbackTitle), t(lz, "quote_rejected.body", nil, fallbackBody)
	case "hired":
		return t(lz, "hired.title", nil, fallbackTitle), resolveBody("hired.body")
	case "gig_completed":
		return t(lz, "gig_completed.title", nil, fallbackTitle), t(lz, "gig_completed.body", nil, fallbackBody)
	case "gig_cancelled":
		return t(lz, "gig_cancelled.title", nil, fallbackTitle), t(lz, "gig_cancelled.body", nil, fallbackBody)
	case "quota_refunded":
		return t(lz, "quota_refunded.title", nil, fallbackTitle), t(lz, "quota_refunded.body", nil, fallbackBody)
	}

	// Unknown type: return fallbacks unchanged.
	return fallbackTitle, fallbackBody
}
