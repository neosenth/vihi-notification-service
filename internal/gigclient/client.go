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

const serviceNameHeader = "X-Service-Name"
const serviceName = "notification-service"

type Client struct {
	client  gigv1connect.InternalGigServiceClient
	timeout time.Duration
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &Client{
		client:  gigv1connect.NewInternalGigServiceClient(httpClient, baseURL, connect.WithGRPC()),
		timeout: timeout,
	}
}

func (c *Client) BatchGetGigsByGigIDs(ctx context.Context, gigIDs []string) (map[string]*gigv1.Gig, error) {
	if len(gigIDs) == 0 {
		return map[string]*gigv1.Gig{}, nil
	}
	req := connect.NewRequest(&gigv1.BatchGetGigsByGigIdsRequest{GigIds: gigIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetGigsByGigIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService BatchGetGigsByGigIds: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Gigs == nil {
		return map[string]*gigv1.Gig{}, nil
	}
	return resp.Msg.Gigs, nil
}
