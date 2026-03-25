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
	KindJobBidReceived   = "job_bid_received"
	KindJobBidOutcome    = "job_bid_outcome"
	KindJobHired         = "job_hired"
	KindJobCompleted     = "job_completed"
	KindJobCancelled     = "job_cancelled"
	KindJobQuotaRefunded = "job_quota_refunded"
	KindJobRating        = "job_rating"
	KindJobHappyCode     = "job_happy_code"
	KindSmartJob         = "smart_job"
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
	ActionOpenJob       = "OPEN_JOB"
	ActionOpenVideo     = "OPEN_VIDEO"
	ActionOpenChat      = "OPEN_CHAT"
	ActionFollowBack    = "FOLLOW_BACK"
	ActionAcceptBid     = "ACCEPT_BID"
	ActionRejectBid     = "REJECT_BID"
	ActionOpenRating    = "OPEN_RATING"
	ActionOpenHappyCode = "OPEN_HAPPY_CODE"
	ActionOpenOrder     = "OPEN_ORDER"
	ActionOpenBids      = "OPEN_BIDS"

	ActionStylePrimary     = "primary"
	ActionStyleSecondary   = "secondary"
	ActionStyleDestructive = "destructive"
	ActionStyleSubtle      = "subtle"

	TargetUser         = "user"
	TargetVideo        = "video"
	TargetComment      = "comment"
	TargetJob          = "job"
	TargetBid          = "bid"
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

func BidReceivedAggregateKey(viewerID, bidID string) string {
	return fmt.Sprintf("job.bid.received:%s:%s", viewerID, bidID)
}

func BidOutcomeAggregateKey(viewerID, bidID string) string {
	return fmt.Sprintf("job.bid.outcome:%s:%s", viewerID, bidID)
}

func JobLifecycleAggregateKey(viewerID, jobID, kind string) string {
	return fmt.Sprintf("job.lifecycle:%s:%s:%s", viewerID, jobID, kind)
}

func SmartJobAggregateKey(viewerID, aggregateKey string) string {
	return fmt.Sprintf("smart.job:%s:%s", viewerID, aggregateKey)
}

func VideoWorkflowAggregateKey(viewerID, videoID, kind string) string {
	return fmt.Sprintf("video.workflow:%s:%s:%s", viewerID, videoID, kind)
}

func SocialAggregateKey(eventID string) string {
	return fmt.Sprintf("social:%s", strings.TrimSpace(eventID))
}
