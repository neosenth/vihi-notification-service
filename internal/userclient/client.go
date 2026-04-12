package userclient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	userv1 "git.xsenth.com/neosenth/vihi-gen-go/user/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/user/v1/userv1connect"
	"github.com/google/uuid"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "notification-service"

type UserSummary struct {
	ID          uuid.UUID
	Username    string
	DisplayName string
	AvatarURL   string
}

type Client struct {
	client  userv1connect.InternalUserServiceClient
	timeout time.Duration
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := userv1connect.NewInternalUserServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

func (c *Client) GetFollowers(
	ctx context.Context,
	userID uuid.UUID,
	limit, offset int,
) ([]uuid.UUID, int64, error) {
	if limit <= 0 {
		limit = 500
	}
	if limit > 1000 {
		limit = 1000
	}
	page := int32(offset/limit + 1)
	pageSize := int32(limit)
	req := connect.NewRequest(&userv1.GetFollowersRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: pageSize,
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)

	resp, err := c.client.GetFollowers(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalUserService GetFollowers: %w", err)
	}

	ids := make([]uuid.UUID, 0, len(resp.Msg.Followers))
	for _, follower := range resp.Msg.Followers {
		if follower == nil || follower.Id == "" {
			continue
		}
		id, err := uuid.Parse(follower.Id)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}

	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	if total == 0 {
		total = int64(len(ids))
	}
	return ids, total, nil
}

func (c *Client) GetUserSummary(ctx context.Context, userID uuid.UUID) (*UserSummary, error) {
	req := connect.NewRequest(&userv1.GetUserRequest{Id: userID.String()})
	req.Header().Set(serviceNameHeader, serviceName)

	resp, err := c.client.GetUser(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalUserService GetUser: %w", err)
	}
	if resp.Msg.User == nil {
		return nil, fmt.Errorf("InternalUserService GetUser: user not found")
	}
	return userToSummary(resp.Msg.User), nil
}

func userToSummary(user *userv1.InternalUser) *UserSummary {
	displayName := strings.TrimSpace(user.FirstName + " " + user.LastName)
	if displayName == "" {
		displayName = user.Username
	}
	id, _ := uuid.Parse(user.Id)
	return &UserSummary{
		ID:          id,
		Username:    user.Username,
		DisplayName: displayName,
		AvatarURL:   user.AvatarUrl,
	}
}
