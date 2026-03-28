package gigclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
)

const (
	serviceNameHeader = "X-Service-Name"
	serviceName       = "notification-service"
)

type Client struct {
	client  gigv1connect.InternalGigServiceClient
	timeout time.Duration
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := gigv1connect.NewInternalGigServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

func (c *Client) BatchGetWorkflowNotificationViews(
	ctx context.Context,
	refs []*gigv1.WorkflowNotificationRef,
) ([]*gigv1.WorkflowNotificationView, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&gigv1.BatchGetWorkflowNotificationViewsRequest{
		Refs: refs,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetWorkflowNotificationViews(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService BatchGetWorkflowNotificationViews: %w", err)
	}
	if resp.Msg == nil {
		return nil, nil
	}
	return resp.Msg.Views, nil
}
