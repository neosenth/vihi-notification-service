package middleware

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
)

// Context key for user ID
type contextKey string

const (
	userIDKey        contextKey = "user_id"
	streamSessionKey contextKey = "stream_session_id"
)

// Headers set by the gateway after JWT validation
const (
	HeaderUserID        = "X-User-ID"
	HeaderAuthenticated = "X-Authenticated"
	HeaderStreamSession = "X-Stream-Session-ID"
)

// Headers for service-to-service communication
const (
	HeaderServiceName = "X-Service-Name" // Name of the calling service
)

// AuthInterceptor implements connect.Interceptor for unary and streaming RPCs.
// Extracts user ID from gateway headers; supports public, internal, and protected endpoints.
func AuthInterceptor(cfg *config.Config) connect.Interceptor {
	return &authInterceptor{cfg: cfg}
}

type authInterceptor struct {
	cfg *config.Config
}

func (i *authInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		ctx, err := i.authenticate(ctx, req.Spec().Procedure, req.Header())
		if err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (i *authInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i *authInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		ctx, err := i.authenticate(ctx, conn.Spec().Procedure, conn.RequestHeader())
		if err != nil {
			return err
		}
		return next(ctx, conn)
	}
}

// authenticate applies gateway auth rules and returns context with user ID or an error.
func (i *authInterceptor) authenticate(ctx context.Context, procedure string, header http.Header) (context.Context, error) {
	// 1. Public endpoints (no auth required)
	if i.cfg.Service.PublicEndpoints[procedure] {
		return ctx, nil
	}

	// 2. Internal endpoints (service-to-service only)
	if i.cfg.Service.InternalEndpoints[procedure] {
		serviceName := header.Get(HeaderServiceName)
		if serviceName == "" {
			return nil, connect.NewError(
				connect.CodePermissionDenied,
				errors.New("internal endpoint - service header required"),
			)
		}
		if header.Get(HeaderUserID) != "" || header.Get(HeaderAuthenticated) != "" {
			return nil, connect.NewError(
				connect.CodePermissionDenied,
				errors.New("internal endpoint - cannot be accessed via gateway"),
			)
		}
		return ctx, nil
	}

	// 3. Protected endpoints: require X-User-ID and X-Authenticated from gateway
	userID := header.Get(HeaderUserID)
	authenticated := header.Get(HeaderAuthenticated)
	if userID == "" {
		return nil, connect.NewError(
			connect.CodeUnauthenticated,
			errors.New("authentication required"),
		)
	}
	if authenticated != "true" {
		return nil, connect.NewError(
			connect.CodeUnauthenticated,
			errors.New("authentication required"),
		)
	}
	uid, err := uuid.Parse(userID)
	if err != nil {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("invalid user id"),
		)
	}
	ctx = context.WithValue(ctx, userIDKey, uid)
	if streamSessionID := header.Get(HeaderStreamSession); streamSessionID != "" {
		ctx = context.WithValue(ctx, streamSessionKey, streamSessionID)
	}
	return ctx, nil
}

// GetUserID extracts user ID from context
func GetUserID(ctx context.Context) (uuid.UUID, bool) {
	userID, ok := ctx.Value(userIDKey).(uuid.UUID)
	return userID, ok
}

// MustGetUserID extracts user ID from context or returns zero UUID
func MustGetUserID(ctx context.Context) uuid.UUID {
	userID, ok := GetUserID(ctx)
	if !ok {
		return uuid.Nil
	}
	return userID
}

// GetStreamSessionID extracts the gateway-stamped stream session id from context.
func GetStreamSessionID(ctx context.Context) string {
	streamSessionID, _ := ctx.Value(streamSessionKey).(string)
	return streamSessionID
}
