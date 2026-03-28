package projector

import (
	"fmt"
	"strings"

	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
)

const (
	KindSocialLike       = "social_like"
	KindSocialComment    = "social_comment"
	KindSocialMention    = "social_mention"
	KindSocialReply      = "social_reply"
	KindSocialMilestone  = "social_milestone"
	KindSocialTrending   = "social_trending"
	KindFollowReceived   = "follow_received"
	KindGigQuoteReceived   = "gig_quote_received"
	KindGigQuoteOutcome    = "gig_quote_outcome"
	KindGigHired         = "gig_hired"
	KindGigCompleted     = "gig_completed"
	KindGigCancelled     = "gig_cancelled"
	KindGigQuotaRefunded = "gig_quota_refunded"
	KindGigRating        = "gig_rating"
	KindGigHappyCode     = "gig_happy_code"
	KindSmartGig         = "smart_gig"
	KindVideoWorkflow    = "video_workflow"
	KindSystem           = "system"

	StateInfo      = "info"
	StatePending   = "pending"
	StateAccepted  = "accepted"
	StateRejected  = "rejected"
	StateWithdrawn = "withdrawn"
	StateCancelled = "cancelled"
	StateHired     = "hired"
	StateCompleted = "completed"
	StateFailed    = "failed"
	StateExpired   = "expired"

	ActionOpenProfile   = "OPEN_PROFILE"
	ActionOpenGig       = "OPEN_GIG"
	ActionOpenVideo     = "OPEN_VIDEO"
	ActionOpenChat      = "OPEN_CHAT"
	ActionFollowBack    = "FOLLOW_BACK"
	ActionAcceptQuote     = "ACCEPT_QUOTE"
	ActionRejectQuote     = "REJECT_QUOTE"
	ActionOpenRating    = "OPEN_RATING"
	ActionOpenHappyCode = "OPEN_HAPPY_CODE"
	ActionOpenOrder     = "OPEN_ORDER"
	ActionOpenQuotes      = "OPEN_QUOTES"

	ActionStylePrimary     = "primary"
	ActionStyleSecondary   = "secondary"
	ActionStyleDestructive = "destructive"
	ActionStyleSubtle      = "subtle"

	TargetUser         = "user"
	TargetVideo        = "video"
	TargetComment      = "comment"
	TargetGig          = "gig"
	TargetQuote          = "quote"
	TargetConversation = "conversation"
	TargetOrder        = "order"
	TargetRating       = "rating"
	TargetSystem       = "system"
)

func CanonicalChatDeepLink(conversationID string) string {
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return ""
	}
	return "vihi://chat/" + conversationID
}

func Action(actionType, label, style, deepLink string, enabled bool) notificationsrepo.NotificationActionRecord {
	return notificationsrepo.NotificationActionRecord{
		Type:     strings.TrimSpace(actionType),
		Label:    strings.TrimSpace(label),
		Style:    strings.TrimSpace(style),
		DeepLink: strings.TrimSpace(deepLink),
		Enabled:  enabled,
	}
}

func FollowAggregateKey(viewerID, actorID string) string {
	return fmt.Sprintf("follow.received:%s:%s", viewerID, actorID)
}

func QuoteReceivedAggregateKey(viewerID, quoteID string) string {
	return fmt.Sprintf("gig.quote.received:%s:%s", viewerID, quoteID)
}

func QuoteOutcomeAggregateKey(viewerID, quoteID string) string {
	return fmt.Sprintf("gig.quote.outcome:%s:%s", viewerID, quoteID)
}

func GigLifecycleAggregateKey(viewerID, gigID, kind string) string {
	return fmt.Sprintf("gig.lifecycle:%s:%s:%s", viewerID, gigID, kind)
}

func SmartGigAggregateKey(viewerID, aggregateKey string) string {
	return fmt.Sprintf("smart.gig:%s:%s", viewerID, aggregateKey)
}

func VideoWorkflowAggregateKey(viewerID, videoID, kind string) string {
	return fmt.Sprintf("video.workflow:%s:%s:%s", viewerID, videoID, kind)
}

func SocialAggregateKey(eventID string) string {
	return fmt.Sprintf("social:%s", strings.TrimSpace(eventID))
}
