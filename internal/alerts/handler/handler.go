package handler

import (
	"context"
	"encoding/json"
	"strings"

	"connectrpc.com/connect"
	alertv1 "git.xsenth.com/neosenth/vihi-gen-go/alert/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/alert/v1/alertv1connect"
	alertprojector "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/projector"
	alertrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/repository"
	alertservice "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/service"
	alertstream "git.xsenth.com/neosenth/vihi-notification-service/internal/alerts/stream"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	basemodels "git.xsenth.com/neosenth/vihi-notification-service/internal/models"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/errutil"
	"github.com/google/uuid"
)

type AlertHandler struct {
	alertService *alertservice.AlertService
}

func NewAlertHandler(alertService *alertservice.AlertService) *AlertHandler {
	return &AlertHandler{alertService: alertService}
}

var _ alertv1connect.AlertServiceHandler = (*AlertHandler)(nil)

func (h *AlertHandler) ListAlerts(
	ctx context.Context,
	req *connect.Request[alertv1.ListAlertsRequest],
) (*connect.Response[alertv1.ListAlertsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	kindFilter := ""
	if req.Msg.KindFilter != nil {
		kindFilter = kindToString(*req.Msg.KindFilter)
	}
	threads, nextCursor, unreadCount, err := h.alertService.ListAlerts(
		ctx,
		userID,
		int(req.Msg.PageSize),
		req.Msg.Cursor,
		req.Msg.UnreadOnly,
		kindFilter,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	items := make([]*alertv1.AlertThread, 0, len(threads))
	for _, thread := range threads {
		items = append(items, threadToProto(thread))
	}
	return connect.NewResponse(&alertv1.ListAlertsResponse{
		Alerts:      items,
		NextCursor:  nextCursor,
		UnreadCount: int32(unreadCount),
	}), nil
}

func (h *AlertHandler) StreamAlerts(
	ctx context.Context,
	req *connect.Request[alertv1.StreamAlertsRequest],
	stream *connect.ServerStream[alertv1.StreamAlertsResponse],
) error {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	events, closeFn, err := h.alertService.SubscribeStreamEvents(ctx, userID)
	if err != nil {
		return errutil.ToConnectError(err)
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	initial, _, _, err := h.alertService.ListAlerts(ctx, userID, 20, "", false, "")
	if err == nil {
		for _, thread := range initial {
			if err := stream.Send(&alertv1.StreamAlertsResponse{
				Event: &alertv1.AlertStreamEvent{
					EventType: alertv1.AlertStreamEventType_ALERT_STREAM_EVENT_TYPE_UPSERT_THREAD,
					Payload: &alertv1.AlertStreamEvent_Thread{
						Thread: threadToProto(thread),
					},
				},
			}); err != nil {
				return err
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case evt, ok := <-events:
			if !ok {
				return nil
			}
			switch evt.EventType {
			case alertstream.EventTypeMarkAllRead:
				if err := stream.Send(&alertv1.StreamAlertsResponse{
					Event: &alertv1.AlertStreamEvent{
						EventType: alertv1.AlertStreamEventType_ALERT_STREAM_EVENT_TYPE_MARK_ALL_READ,
						Payload: &alertv1.AlertStreamEvent_MarkAllRead{
							MarkAllRead: &alertv1.MarkAllReadEvent{ThreadVersion: evt.ThreadVersion},
						},
					},
				}); err != nil {
					return err
				}
			case alertstream.EventTypeDeleteThread:
				if err := stream.Send(&alertv1.StreamAlertsResponse{
					Event: &alertv1.AlertStreamEvent{
						EventType: alertv1.AlertStreamEventType_ALERT_STREAM_EVENT_TYPE_DELETE_THREAD,
						Payload: &alertv1.AlertStreamEvent_DeleteThread{
							DeleteThread: &alertv1.DeleteAlertThreadEvent{
								AlertId:       evt.AlertID,
								AggregateKey:  evt.AggregateKey,
								ThreadVersion: evt.ThreadVersion,
							},
						},
					},
				}); err != nil {
					return err
				}
			default:
				alertID, err := uuid.Parse(evt.AlertID)
				if err != nil {
					continue
				}
				thread, err := h.alertService.GetThreadByID(ctx, userID, alertID)
				if err != nil || thread == nil {
					continue
				}
				if err := stream.Send(&alertv1.StreamAlertsResponse{
					Event: &alertv1.AlertStreamEvent{
						EventType: alertv1.AlertStreamEventType_ALERT_STREAM_EVENT_TYPE_UPSERT_THREAD,
						Payload: &alertv1.AlertStreamEvent_Thread{
							Thread: threadToProto(*thread),
						},
					},
				}); err != nil {
					return err
				}
			}
		}
	}
}

func (h *AlertHandler) MarkAlertRead(
	ctx context.Context,
	req *connect.Request[alertv1.MarkAlertReadRequest],
) (*connect.Response[alertv1.MarkAlertReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	alertID, err := uuid.Parse(req.Msg.AlertId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	thread, err := h.alertService.MarkAlertRead(ctx, userID, alertID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &alertv1.MarkAlertReadResponse{Success: thread != nil}
	if thread != nil {
		resp.Alert = threadToProto(*thread)
	}
	return connect.NewResponse(resp), nil
}

func (h *AlertHandler) MarkAllAlertsRead(
	ctx context.Context,
	req *connect.Request[alertv1.MarkAllAlertsReadRequest],
) (*connect.Response[alertv1.MarkAllAlertsReadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	count, version, err := h.alertService.MarkAllAlertsRead(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&alertv1.MarkAllAlertsReadResponse{
		Success:       true,
		MarkedCount:   int32(count),
		ThreadVersion: version,
	}), nil
}

func (h *AlertHandler) GetUnreadAlertCount(
	ctx context.Context,
	req *connect.Request[alertv1.GetUnreadAlertCountRequest],
) (*connect.Response[alertv1.GetUnreadAlertCountResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	count, err := h.alertService.GetUnreadCount(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&alertv1.GetUnreadAlertCountResponse{Count: int32(count)}), nil
}

func threadToProto(thread alertrepo.AlertThread) *alertv1.AlertThread {
	out := &alertv1.AlertThread{
		Id:            thread.ID.String(),
		AggregateKey:  thread.AggregateKey,
		Kind:          kindToProto(thread.Kind),
		State:         stateToProto(thread.State),
		Title:         thread.Title,
		Body:          thread.Body,
		Target:        &alertv1.AlertTarget{Type: targetTypeToProto(thread.TargetType), Id: thread.TargetID},
		IsRead:        thread.IsRead,
		CreatedAt:     thread.CreatedAt.Unix(),
		UpdatedAt:     thread.UpdatedAt.Unix(),
		ThreadVersion: thread.ThreadVersion,
	}
	if thread.TargetParentID.Valid {
		out.Target.ParentId = thread.TargetParentID.String
	}
	if len(thread.Metadata) > 0 {
		meta := map[string]string{}
		_ = json.Unmarshal(thread.Metadata, &meta)
		out.Metadata = meta
	}
	if thread.ActorID.Valid || thread.ActorUsername.Valid || thread.ActorDisplayName.Valid || thread.ActorAvatarURL.Valid {
		out.Actor = &alertv1.AlertActor{
			Username:    thread.ActorUsername.String,
			DisplayName: thread.ActorDisplayName.String,
			AvatarUrl:   thread.ActorAvatarURL.String,
		}
		if thread.ActorID.Valid {
			out.Actor.UserId = thread.ActorID.UUID.String()
		}
	}
	if action := actionToProto(
		thread.PrimaryActionType,
		thread.PrimaryActionLabel,
		thread.PrimaryActionStyle,
		thread.PrimaryActionDeepLink,
		thread.PrimaryActionEnabled,
	); action != nil {
		out.PrimaryAction = action
	}
	if action := actionToProto(
		thread.SecondaryActionType,
		thread.SecondaryActionLabel,
		thread.SecondaryActionStyle,
		thread.SecondaryActionDeepLink,
		thread.SecondaryActionEnabled,
	); action != nil {
		out.SecondaryAction = action
	}
	if thread.ConversationID.Valid {
		value := thread.ConversationID.UUID.String()
		out.ConversationId = &value
	}
	if thread.JobID.Valid {
		value := thread.JobID.UUID.String()
		out.JobId = &value
	}
	if thread.BidID.Valid {
		value := thread.BidID.UUID.String()
		out.BidId = &value
	}
	if thread.VideoID.Valid {
		value := thread.VideoID.UUID.String()
		out.VideoId = &value
	}
	return out
}

func actionToProto(
	actionType basemodels.NullString,
	label basemodels.NullString,
	style basemodels.NullString,
	deepLink basemodels.NullString,
	enabled bool,
) *alertv1.AlertAction {
	if !actionType.Valid {
		return nil
	}
	return &alertv1.AlertAction{
		ActionType: actionTypeToProto(actionType.String),
		Label:      label.String,
		Style:      actionStyleToProto(style.String),
		DeepLink:   deepLink.String,
		Enabled:    enabled,
	}
}

func kindToString(kind alertv1.AlertKind) string {
	switch kind {
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_LIKE:
		return alertprojector.KindSocialLike
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_COMMENT:
		return alertprojector.KindSocialComment
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_MENTION:
		return alertprojector.KindSocialMention
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_REPLY:
		return alertprojector.KindSocialReply
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_MILESTONE:
		return alertprojector.KindSocialMilestone
	case alertv1.AlertKind_ALERT_KIND_SOCIAL_TRENDING:
		return alertprojector.KindSocialTrending
	case alertv1.AlertKind_ALERT_KIND_FOLLOW_RECEIVED:
		return alertprojector.KindFollowReceived
	case alertv1.AlertKind_ALERT_KIND_JOB_BID_RECEIVED:
		return alertprojector.KindJobBidReceived
	case alertv1.AlertKind_ALERT_KIND_JOB_BID_OUTCOME:
		return alertprojector.KindJobBidOutcome
	case alertv1.AlertKind_ALERT_KIND_JOB_HIRED:
		return alertprojector.KindJobHired
	case alertv1.AlertKind_ALERT_KIND_JOB_COMPLETED:
		return alertprojector.KindJobCompleted
	case alertv1.AlertKind_ALERT_KIND_JOB_CANCELLED:
		return alertprojector.KindJobCancelled
	case alertv1.AlertKind_ALERT_KIND_JOB_QUOTA_REFUNDED:
		return alertprojector.KindJobQuotaRefunded
	case alertv1.AlertKind_ALERT_KIND_JOB_RATING:
		return alertprojector.KindJobRating
	case alertv1.AlertKind_ALERT_KIND_JOB_HAPPY_CODE:
		return alertprojector.KindJobHappyCode
	case alertv1.AlertKind_ALERT_KIND_SMART_JOB:
		return alertprojector.KindSmartJob
	case alertv1.AlertKind_ALERT_KIND_VIDEO_WORKFLOW:
		return alertprojector.KindVideoWorkflow
	case alertv1.AlertKind_ALERT_KIND_SYSTEM:
		return alertprojector.KindSystem
	default:
		return ""
	}
}

func kindToProto(kind string) alertv1.AlertKind {
	switch strings.TrimSpace(kind) {
	case alertprojector.KindSocialLike:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_LIKE
	case alertprojector.KindSocialComment:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_COMMENT
	case alertprojector.KindSocialMention:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_MENTION
	case alertprojector.KindSocialReply:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_REPLY
	case alertprojector.KindSocialMilestone:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_MILESTONE
	case alertprojector.KindSocialTrending:
		return alertv1.AlertKind_ALERT_KIND_SOCIAL_TRENDING
	case alertprojector.KindFollowReceived:
		return alertv1.AlertKind_ALERT_KIND_FOLLOW_RECEIVED
	case alertprojector.KindJobBidReceived:
		return alertv1.AlertKind_ALERT_KIND_JOB_BID_RECEIVED
	case alertprojector.KindJobBidOutcome:
		return alertv1.AlertKind_ALERT_KIND_JOB_BID_OUTCOME
	case alertprojector.KindJobHired:
		return alertv1.AlertKind_ALERT_KIND_JOB_HIRED
	case alertprojector.KindJobCompleted:
		return alertv1.AlertKind_ALERT_KIND_JOB_COMPLETED
	case alertprojector.KindJobCancelled:
		return alertv1.AlertKind_ALERT_KIND_JOB_CANCELLED
	case alertprojector.KindJobQuotaRefunded:
		return alertv1.AlertKind_ALERT_KIND_JOB_QUOTA_REFUNDED
	case alertprojector.KindJobRating:
		return alertv1.AlertKind_ALERT_KIND_JOB_RATING
	case alertprojector.KindJobHappyCode:
		return alertv1.AlertKind_ALERT_KIND_JOB_HAPPY_CODE
	case alertprojector.KindSmartJob:
		return alertv1.AlertKind_ALERT_KIND_SMART_JOB
	case alertprojector.KindVideoWorkflow:
		return alertv1.AlertKind_ALERT_KIND_VIDEO_WORKFLOW
	case alertprojector.KindSystem:
		return alertv1.AlertKind_ALERT_KIND_SYSTEM
	default:
		return alertv1.AlertKind_ALERT_KIND_UNSPECIFIED
	}
}

func stateToProto(state string) alertv1.AlertState {
	switch strings.TrimSpace(state) {
	case alertprojector.StatePending:
		return alertv1.AlertState_ALERT_STATE_PENDING
	case alertprojector.StateAccepted:
		return alertv1.AlertState_ALERT_STATE_ACCEPTED
	case "denied":
		return alertv1.AlertState_ALERT_STATE_REJECTED
	case alertprojector.StateRejected:
		return alertv1.AlertState_ALERT_STATE_REJECTED
	case alertprojector.StateWithdrawn:
		return alertv1.AlertState_ALERT_STATE_WITHDRAWN
	case alertprojector.StateCancelled:
		return alertv1.AlertState_ALERT_STATE_CANCELLED
	case alertprojector.StateHired:
		return alertv1.AlertState_ALERT_STATE_HIRED
	case alertprojector.StateCompleted:
		return alertv1.AlertState_ALERT_STATE_COMPLETED
	case alertprojector.StateFailed:
		return alertv1.AlertState_ALERT_STATE_FAILED
	case alertprojector.StateExpired:
		return alertv1.AlertState_ALERT_STATE_EXPIRED
	default:
		return alertv1.AlertState_ALERT_STATE_INFO
	}
}

func actionTypeToProto(actionType string) alertv1.AlertActionType {
	switch strings.TrimSpace(actionType) {
	case alertprojector.ActionOpenProfile:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_PROFILE
	case alertprojector.ActionOpenJob:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_JOB
	case alertprojector.ActionOpenVideo:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_VIDEO
	case alertprojector.ActionOpenChat:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_CHAT
	case alertprojector.ActionFollowBack:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_FOLLOW_BACK
	case alertprojector.ActionAcceptBid:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_ACCEPT_BID
	case alertprojector.ActionRejectBid:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_REJECT_BID
	case alertprojector.ActionOpenRating:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_RATING
	case alertprojector.ActionOpenHappyCode:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_HAPPY_CODE
	case alertprojector.ActionOpenOrder:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_ORDER
	case alertprojector.ActionOpenBids:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_OPEN_BIDS
	default:
		return alertv1.AlertActionType_ALERT_ACTION_TYPE_UNSPECIFIED
	}
}

func actionStyleToProto(style string) alertv1.AlertActionStyle {
	switch strings.TrimSpace(style) {
	case alertprojector.ActionStylePrimary:
		return alertv1.AlertActionStyle_ALERT_ACTION_STYLE_PRIMARY
	case alertprojector.ActionStyleSecondary:
		return alertv1.AlertActionStyle_ALERT_ACTION_STYLE_SECONDARY
	case alertprojector.ActionStyleDestructive:
		return alertv1.AlertActionStyle_ALERT_ACTION_STYLE_DESTRUCTIVE
	case alertprojector.ActionStyleSubtle:
		return alertv1.AlertActionStyle_ALERT_ACTION_STYLE_SUBTLE
	default:
		return alertv1.AlertActionStyle_ALERT_ACTION_STYLE_UNSPECIFIED
	}
}

func targetTypeToProto(targetType string) alertv1.AlertTargetType {
	switch strings.TrimSpace(targetType) {
	case alertprojector.TargetUser:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_USER
	case alertprojector.TargetVideo:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_VIDEO
	case alertprojector.TargetComment:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_COMMENT
	case alertprojector.TargetJob:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_JOB
	case alertprojector.TargetBid:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_BID
	case alertprojector.TargetConversation:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_CONVERSATION
	case alertprojector.TargetOrder:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_ORDER
	case alertprojector.TargetRating:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_RATING
	default:
		return alertv1.AlertTargetType_ALERT_TARGET_TYPE_SYSTEM
	}
}
