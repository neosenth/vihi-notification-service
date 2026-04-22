package feedclient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "notification-service"

type Client struct {
	client  feedv1connect.InternalFeedServiceClient
	timeout time.Duration
}

type FeedItem struct {
	ContentID     string
	CreatorID     string
	CreatorName   string
	CreatorHandle string
	CreatorAvatar string
	Body          string
	ThumbnailURL  string
	GigTitle      string
	GigType       string
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &Client{
		client:  feedv1connect.NewInternalFeedServiceClient(httpClient, baseURL, connect.WithGRPC()),
		timeout: timeout,
	}
}

func (c *Client) GetNotificationRecipientsForContent(
	ctx context.Context,
	contentID string,
	followingLimit int32,
	interestLimit int32,
	totalLimit int32,
) (*feedv1.GetNotificationRecipientsForContentResponse, error) {
	req := connect.NewRequest(&feedv1.GetNotificationRecipientsForContentRequest{
		ContentId:      contentID,
		FollowingLimit: &followingLimit,
		InterestLimit:  &interestLimit,
		TotalLimit:     &totalLimit,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetNotificationRecipientsForContent(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalFeedService GetNotificationRecipientsForContent: %w", err)
	}
	return resp.Msg, nil
}

func (c *Client) GetFeedItemByContentID(ctx context.Context, contentID string) (*FeedItem, error) {
	req := connect.NewRequest(&feedv1.GetFeedItemByContentIdRequest{ContentId: contentID})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetFeedItemByContentId(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalFeedService GetFeedItemByContentId: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Item == nil {
		return nil, nil
	}
	item := resp.Msg.Item
	out := &FeedItem{
		ContentID:    item.GetContentId(),
		CreatorID:    item.GetCreatorId(),
		Body:         localizedText(item.GetBody()),
		ThumbnailURL: strings.TrimSpace(item.GetThumbnailUrl()),
	}
	if item.Creator != nil {
		out.CreatorName = firstNonEmpty(strings.TrimSpace(item.Creator.DisplayName), strings.TrimSpace(item.Creator.Username))
		out.CreatorHandle = strings.TrimSpace(item.Creator.Username)
		out.CreatorAvatar = strings.TrimSpace(item.Creator.AvatarUrl)
	}
	if item.Gig != nil {
		gigType := ""
		if value := strings.TrimPrefix(item.Gig.GetGigType().String(), "GIG_TYPE_"); value != "" && value != "UNSPECIFIED" {
			gigType = strings.ToLower(value)
		}
		out.GigTitle = localizedText(item.Gig.Title)
		out.GigType = gigType
	}
	return out, nil
}

func localizedText(text interface {
	GetDisplayText() string
	GetSourceText() string
}) string {
	if text == nil {
		return ""
	}
	if display := strings.TrimSpace(text.GetDisplayText()); display != "" {
		return display
	}
	return strings.TrimSpace(text.GetSourceText())
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
