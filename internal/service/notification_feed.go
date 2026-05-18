package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

const notificationFeedActiveWindow = 7 * 24 * time.Hour

const (
	messageKeyLike         = "social_like"
	messageKeyComment      = "social_comment"
	messageKeyMention      = "social_mention"
	messageKeyReply        = "social_reply"
	messageKeyFollow       = "follow_received"
	messageKeyQuote        = "quote_received"
	messageKeyQuoteOutcome = "quote_outcome"
	messageKeyQuotaRefund  = "quote_quota_refunded"
	messageKeyVideoReady   = "video_ready"
	messageKeyMilestone    = "milestone"
	messageKeyTrending     = "social_trending"
	messageKeyNewPost      = "creator_new_post"
	messageKeyVerification = "identity_verification"
	messageKeySystem       = "system"
)

func feedMetadata(raw json.RawMessage) map[string]string {
	if len(raw) == 0 {
		return map[string]string{}
	}
	meta := map[string]string{}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return map[string]string{}
	}
	return meta
}

func feedMessageKey(notifType string) string {
	switch strings.TrimSpace(notifType) {
	case models.NotificationTypeLike:
		return messageKeyLike
	case models.NotificationTypeComment:
		return messageKeyComment
	case models.NotificationTypeMention:
		return messageKeyMention
	case models.NotificationTypeReply:
		return messageKeyReply
	case models.NotificationTypeFollow:
		return messageKeyFollow
	case models.NotificationTypeNewQuote:
		return messageKeyQuote
	case models.NotificationTypeQuoteAccepted, models.NotificationTypeQuoteRejected:
		return messageKeyQuoteOutcome
	case models.NotificationTypeQuotaRefunded:
		return messageKeyQuotaRefund
	case models.NotificationTypeVideoReady:
		return messageKeyVideoReady
	case models.NotificationTypeMilestone:
		return messageKeyMilestone
	case models.NotificationTypeTrending:
		return messageKeyTrending
	case models.NotificationTypeNewPost:
		return messageKeyNewPost
	case models.NotificationTypeSelfieVerification, models.NotificationTypeGovernmentIDVerification:
		return messageKeyVerification
	default:
		return messageKeySystem
	}
}

func feedHeadline(notifType string, metadata map[string]string, title string) string {
	switch strings.TrimSpace(notifType) {
	case models.NotificationTypeNewQuote, models.NotificationTypeQuoteAccepted, models.NotificationTypeQuoteRejected, models.NotificationTypeQuotaRefunded:
		return "Quote alert"
	case models.NotificationTypeSelfieVerification, models.NotificationTypeGovernmentIDVerification:
		return firstNonEmpty(metadata["push_title"], title, "Selfie verification")
	default:
		return ""
	}
}

func isGroupableNotificationType(notifType string) bool {
	switch strings.TrimSpace(notifType) {
	case models.NotificationTypeLike,
		models.NotificationTypeComment,
		models.NotificationTypeMention,
		models.NotificationTypeReply,
		models.NotificationTypeFollow:
		return true
	default:
		return false
	}
}

func feedGroupKey(notifType string, metadata map[string]string) string {
	switch strings.TrimSpace(notifType) {
	case models.NotificationTypeLike, models.NotificationTypeComment, models.NotificationTypeMention:
		if contentID := firstNonEmpty(metadata["content_id"], metadata["video_id"]); contentID != "" {
			return notifType + ":content:" + contentID
		}
	case models.NotificationTypeReply:
		if parentCommentID := strings.TrimSpace(metadata["parent_comment_id"]); parentCommentID != "" {
			return notifType + ":parent_comment:" + parentCommentID
		}
		if contentID := firstNonEmpty(metadata["content_id"], metadata["video_id"]); contentID != "" {
			return notifType + ":content:" + contentID
		}
	case models.NotificationTypeFollow:
		return notifType + ":follow"
	}
	return notifType + ":single"
}

func feedSnippet(notifType string, body string, groupedCount int) sql.NullString {
	if groupedCount != 1 {
		return sql.NullString{}
	}
	switch strings.TrimSpace(notifType) {
	case models.NotificationTypeSelfieVerification, models.NotificationTypeGovernmentIDVerification:
		snippet := sanitizeFeedSnippet(body)
		if snippet != "" {
			return sql.NullString{String: snippet, Valid: true}
		}
	case models.NotificationTypeComment, models.NotificationTypeMention, models.NotificationTypeReply:
		snippet := sanitizeFeedSnippet(body)
		if snippet != "" {
			return sql.NullString{String: snippet, Valid: true}
		}
	}
	return sql.NullString{}
}

func sanitizeFeedSnippet(body string) string {
	snippet := strings.TrimSpace(body)
	if snippet == "" {
		return ""
	}
	return strings.Join(strings.Fields(snippet), " ")
}

func actorPreviewFromNotification(
	notif *models.Notification,
	metadata map[string]string,
) *models.NotificationActorPreview {
	if notif == nil {
		return nil
	}
	userID := firstNonEmpty(
		metadata["actor_user_id"],
		metadata["sender_id"],
		metadata["follower_id"],
	)
	if notif.ActorID.Valid {
		userID = notif.ActorID.UUID.String()
	}
	username := firstNonEmpty(
		metadata["actor_username"],
		metadata["sender_username"],
		metadata["follower_username"],
	)
	displayName := notificationDisplayName(firstNonEmpty(
		metadata["actor_display_name"],
		metadata["sender_display_name"],
		metadata["follower_display_name"],
		username,
	))
	avatarURL := firstNonEmpty(
		metadata["actor_avatar_url"],
		metadata["sender_avatar_url"],
		metadata["follower_avatar_url"],
	)
	if userID == "" && username == "" && displayName == "" && avatarURL == "" {
		return nil
	}
	return &models.NotificationActorPreview{
		UserID:      userID,
		Username:    username,
		DisplayName: displayName,
		AvatarURL:   avatarURL,
	}
}

func parsePreviewActors(raw json.RawMessage) []models.NotificationActorPreview {
	if len(raw) == 0 {
		return nil
	}
	var previews []models.NotificationActorPreview
	if err := json.Unmarshal(raw, &previews); err != nil {
		return nil
	}
	return previews
}

func encodePreviewActors(previews []models.NotificationActorPreview) json.RawMessage {
	if len(previews) == 0 {
		return json.RawMessage("[]")
	}
	payload, err := json.Marshal(previews)
	if err != nil {
		return json.RawMessage("[]")
	}
	return payload
}

func mergePreviewActors(
	current []models.NotificationActorPreview,
	latest *models.NotificationActorPreview,
) []models.NotificationActorPreview {
	if latest == nil {
		if len(current) > 3 {
			return append([]models.NotificationActorPreview(nil), current[:3]...)
		}
		return append([]models.NotificationActorPreview(nil), current...)
	}
	out := make([]models.NotificationActorPreview, 0, 3)
	seen := map[string]struct{}{}
	appendActor := func(actor models.NotificationActorPreview) {
		key := strings.TrimSpace(actor.UserID)
		if key == "" {
			key = strings.TrimSpace(actor.Username)
		}
		if key == "" {
			key = strings.TrimSpace(actor.DisplayName)
		}
		if key == "" {
			return
		}
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		out = append(out, actor)
	}
	appendActor(*latest)
	for _, actor := range current {
		if len(out) >= 3 {
			break
		}
		appendActor(actor)
	}
	if len(out) > 3 {
		out = out[:3]
	}
	return out
}

func fallbackBodyForFeedItem(item *models.NotificationFeedItem) string {
	if item == nil {
		return ""
	}
	metadata := feedMetadata(item.Metadata)
	previewActors := parsePreviewActors(item.PreviewActors)
	var actorOne, actorTwo string
	if len(previewActors) > 0 {
		actorOne = firstNonEmpty(
			notificationDisplayName(previewActors[0].DisplayName),
			previewActors[0].Username,
		)
	}
	if len(previewActors) > 1 {
		actorTwo = firstNonEmpty(
			notificationDisplayName(previewActors[1].DisplayName),
			previewActors[1].Username,
		)
	}
	additionalActors := item.DistinctActorCount - len(previewActors)
	if additionalActors < 0 {
		additionalActors = 0
	}
	isGrouped := item.GroupedCount > 1

	switch strings.TrimSpace(item.MessageKey) {
	case messageKeyLike:
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "liked your video", "liked your video", isGrouped)
	case messageKeyFollow:
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "started following you", "started following you", isGrouped)
	case messageKeyComment:
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "commented on your video", "commented on your video", true)
		}
		if actorOne != "" {
			return actorOne + " commented:"
		}
		return "Commented on your video"
	case messageKeyMention:
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "mentioned you in comments", "mentioned you in comments", true)
		}
		if actorOne != "" {
			return actorOne + " mentioned you:"
		}
		return "Mentioned you in comments"
	case messageKeyReply:
		if isGrouped {
			return renderGroupedSentence(actorOne, actorTwo, additionalActors, "replied to your comment", "replied to your comment", true)
		}
		if actorOne != "" {
			return actorOne + " replied to your comment."
		}
		return "Replied to your comment."
	case messageKeyQuote:
		if actorOne != "" {
			return actorOne + " sent a quote."
		}
		return "Someone sent a quote."
	case messageKeyQuoteOutcome:
		if strings.TrimSpace(metadata["quote_status"]) == "accepted" {
			return "Your quote was accepted."
		}
		return firstNonEmpty(metadata["quote_outcome_body"], "Your quote was not selected.")
	case messageKeyQuotaRefund:
		return "Your quote quota has been refunded."
	case messageKeyVideoReady:
		return "Your video is ready to watch."
	case messageKeyMilestone:
		if value := strings.TrimSpace(metadata["milestone_value"]); value != "" {
			return fmt.Sprintf("You reached %s followers.", value)
		}
		return "You reached a new milestone."
	case messageKeyTrending:
		return renderGroupedSentence(actorOne, actorTwo, additionalActors, "shared your video", "shared your video", isGrouped)
	case messageKeyNewPost:
		if creator := firstNonEmpty(metadata["actor_display_name"], metadata["actor_username"]); creator != "" {
			if title := strings.TrimSpace(metadata["gig_title"]); title != "" {
				return fmt.Sprintf("%s posted: %s", creator, title)
			}
			return fmt.Sprintf("%s posted something new.", creator)
		}
		return firstNonEmpty(strings.TrimSpace(metadata["message_preview"]), "A creator you may like posted something new.")
	case messageKeyVerification:
		return firstNonEmpty(strings.TrimSpace(metadata["push_body"]), strings.TrimSpace(metadata["body_fallback"]))
	default:
		return firstNonEmpty(strings.TrimSpace(metadata["message_preview"]), strings.TrimSpace(metadata["body_fallback"]))
	}
}

func renderGroupedSentence(
	actorOne string,
	actorTwo string,
	additionalActors int,
	singularTail string,
	groupedTail string,
	isGrouped bool,
) string {
	if !isGrouped {
		if actorOne != "" {
			return actorOne + " " + singularTail
		}
		return strings.Title(singularTail)
	}
	switch {
	case actorOne != "" && actorTwo != "" && additionalActors > 0:
		return fmt.Sprintf("%s, %s and %d others %s", actorOne, actorTwo, additionalActors, groupedTail)
	case actorOne != "" && actorTwo != "":
		return fmt.Sprintf("%s and %s %s", actorOne, actorTwo, groupedTail)
	case actorOne != "" && additionalActors > 0:
		return fmt.Sprintf("%s and %d others %s", actorOne, additionalActors, groupedTail)
	case actorOne != "":
		return actorOne + " " + groupedTail
	default:
		return strings.Title(groupedTail)
	}
}

func (s *NotificationService) ensureFeedProjection(
	ctx context.Context,
	userID uuid.UUID,
) error {
	rawNotifications, err := s.notifRepo.ListUnprojectedRawNotificationsForUser(ctx, userID)
	if err != nil {
		return err
	}
	if len(rawNotifications) == 0 {
		return nil
	}
	return s.notifRepo.WithTx(ctx, func(tx *sqlx.Tx) error {
		for _, raw := range rawNotifications {
			notif := raw
			if _, err := s.upsertFeedItemTx(ctx, tx, &notif); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *NotificationService) upsertFeedItemTx(
	ctx context.Context,
	tx *sqlx.Tx,
	notif *models.Notification,
) (*models.NotificationFeedItem, error) {
	if notif == nil {
		return nil, fmt.Errorf("notification is required")
	}
	metadata := feedMetadata(notif.Data)
	groupKey := feedGroupKey(notif.Type, metadata)
	groupable := isGroupableNotificationType(notif.Type)

	var item *models.NotificationFeedItem
	var err error
	if groupable {
		if err := s.feedRepo.AcquireFeedItemGroupLockTx(
			ctx,
			tx,
			notif.UserID,
			notif.Type,
			groupKey,
		); err != nil {
			return nil, err
		}
		item, err = s.feedRepo.FindActiveFeedItemForUpdateTx(
			ctx,
			tx,
			notif.UserID,
			notif.Type,
			groupKey,
			notif.CreatedAt.Add(-notificationFeedActiveWindow),
		)
		if err != nil {
			return nil, err
		}
	}

	preview := actorPreviewFromNotification(notif, metadata)
	if item == nil {
		previews := mergePreviewActors(nil, preview)
		distinctActorCount := 0
		if preview != nil {
			distinctActorCount = 1
		}
		item = &models.NotificationFeedItem{
			UserID:               notif.UserID,
			Type:                 notif.Type,
			GroupKey:             groupKey,
			LatestNotificationID: notif.ID,
			MessageKey:           feedMessageKey(notif.Type),
			Headline:             feedHeadline(notif.Type, metadata, notif.Title),
			Snippet:              models.NullString{NullString: feedSnippet(notif.Type, notif.Body.String, 1)},
			Metadata:             notif.Data,
			PreviewActors:        encodePreviewActors(previews),
			GroupedCount:         1,
			DistinctActorCount:   distinctActorCount,
			UnreadMemberCount:    boolToInt(!notif.IsRead),
			IsRead:               notif.IsRead,
			TargetType:           notif.TargetType,
			TargetID:             notif.TargetID,
			LastActivityAt:       notif.CreatedAt,
		}
		if err := s.feedRepo.CreateFeedItemTx(ctx, tx, item); err != nil {
			return nil, err
		}
	} else {
		alreadyCounted := false
		if preview != nil {
			actorID := firstNonEmpty(preview.UserID, preview.Username, preview.DisplayName)
			alreadyCounted, err = s.feedRepo.FeedItemActorExistsTx(ctx, tx, item.ID, actorID)
			if err != nil {
				return nil, err
			}
		}
		item.LatestNotificationID = notif.ID
		item.MessageKey = feedMessageKey(notif.Type)
		item.Headline = feedHeadline(notif.Type, metadata, notif.Title)
		item.Metadata = notif.Data
		item.GroupedCount++
		item.UnreadMemberCount += boolToInt(!notif.IsRead)
		item.IsRead = item.UnreadMemberCount == 0
		item.LastActivityAt = notif.CreatedAt
		item.TargetType = notif.TargetType
		item.TargetID = notif.TargetID
		if preview != nil && !alreadyCounted {
			item.DistinctActorCount++
		}
		item.PreviewActors = encodePreviewActors(
			mergePreviewActors(parsePreviewActors(item.PreviewActors), preview),
		)
		item.Snippet = models.NullString{
			NullString: feedSnippet(notif.Type, notif.Body.String, item.GroupedCount),
		}
		if err := s.feedRepo.UpdateFeedItemTx(ctx, tx, item); err != nil {
			return nil, err
		}
	}

	notif.FeedItemID = models.NullUUID{UUID: item.ID, Valid: true}
	if err := s.notifRepo.UpdateFeedItemIDTx(ctx, tx, notif.ID, item.ID); err != nil {
		return nil, err
	}
	return item, nil
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
