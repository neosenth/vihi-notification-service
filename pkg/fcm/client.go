package fcm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// Max length in bytes for apns-collapse-id (APNS limit); Android collapse_key is more lenient.
const (
	maxCollapseKeyBytes       = 64
	maxNotificationTitleBytes = 180
	maxNotificationBodyBytes  = 1024
)

const firebaseMessagingScope = "https://www.googleapis.com/auth/firebase.messaging"

// minimal struct to validate Google service account JSON shape (do not log or expose fields)
type serviceAccountShape struct {
	Type string `json:"type"`
}

func validateServiceAccountJSON(jsonBytes []byte) error {
	var shape serviceAccountShape
	if err := json.Unmarshal(jsonBytes, &shape); err != nil {
		return fmt.Errorf("FCM credentials: invalid JSON: %w", err)
	}
	if shape.Type != "service_account" {
		return fmt.Errorf("FCM credentials: expected Google service account JSON with \"type\": \"service_account\"; got type %q (ensure secret fcm.credentials_json is the full JSON from Firebase/Google Cloud Console)", shape.Type)
	}
	return nil
}

// Client handles Firebase Cloud Messaging HTTP v1 API with OAuth2 service account auth.
// Never logs tokens or credential content.
type Client struct {
	httpClient  *http.Client
	projectID   string
	baseURL     string
	tokenSource oauth2.TokenSource
	tokenMu     sync.Mutex
}

// NewClient creates a new FCM client. Loads credentials from FCM_CREDENTIALS file path.
// Do not pass credentials via env as string to avoid exposure in process listing.
func NewClient(cfg *config.FCMConfig) (*Client, error) {
	if !cfg.Enabled {
		return nil, fmt.Errorf("FCM is not enabled")
	}
	if cfg.ProjectID == "" {
		return nil, fmt.Errorf("FCM project ID is required")
	}

	c := &Client{
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
		projectID: cfg.ProjectID,
		baseURL:   fmt.Sprintf("https://fcm.googleapis.com/v1/projects/%s/messages:send", cfg.ProjectID),
	}

	if cfg.Credentials != "" {
		jsonBytes, err := os.ReadFile(cfg.Credentials)
		if err != nil {
			return nil, fmt.Errorf("FCM credentials file: %w", err)
		}
		if err := validateServiceAccountJSON(jsonBytes); err != nil {
			return nil, err
		}
		creds, err := google.CredentialsFromJSON(context.Background(), jsonBytes, firebaseMessagingScope)
		if err != nil {
			return nil, fmt.Errorf("FCM credentials from JSON: %w (ensure secret fcm.credentials_json is the full Google service account JSON with \"type\": \"service_account\")", err)
		}
		c.tokenSource = creds.TokenSource
	}

	return c, nil
}

// getToken returns a valid OAuth2 access token, refreshing if necessary. Safe for concurrent use.
func (c *Client) getToken(ctx context.Context) (string, error) {
	if c.tokenSource == nil {
		return "", fmt.Errorf("FCM credentials not configured (set FCM_CREDENTIALS to service account JSON path)")
	}
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	tok, err := c.tokenSource.Token()
	if err != nil {
		return "", fmt.Errorf("FCM token: %w", err)
	}
	return tok.AccessToken, nil
}

// Message represents an FCM message
type Message struct {
	Token        string            `json:"token,omitempty"`
	Notification *Notification     `json:"notification,omitempty"`
	Data         map[string]string `json:"data,omitempty"`
	Android      *AndroidConfig    `json:"android,omitempty"`
	APNS         *APNSConfig       `json:"apns,omitempty"`
}

// Notification represents notification payload
type Notification struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Image string `json:"image,omitempty"`
}

// AndroidConfig for Android-specific settings
type AndroidConfig struct {
	Priority    string            `json:"priority,omitempty"`    // "normal" or "high"
	CollapseKey string            `json:"collapseKey,omitempty"` // same key replaces previous notification
	Data        map[string]string `json:"data,omitempty"`
}

// APNSConfig for iOS-specific settings
type APNSConfig struct {
	Headers map[string]string `json:"headers,omitempty"`
	Payload *APNSPayload      `json:"payload,omitempty"`
}

// APNSPayload for iOS notification
type APNSPayload struct {
	Aps *Aps `json:"aps,omitempty"`
}

// Aps for iOS notification settings
type Aps struct {
	Alert    *Alert `json:"alert,omitempty"`
	Badge    int    `json:"badge,omitempty"`
	Sound    string `json:"sound,omitempty"`
	Priority int    `json:"priority,omitempty"` // 5 = low, 10 = high
}

// Alert for iOS
type Alert struct {
	Title string `json:"title,omitempty"`
	Body  string `json:"body,omitempty"`
}

// SendRequest wraps the message
type SendRequest struct {
	Message *Message `json:"message"`
}

// SendResponse from FCM
type SendResponse struct {
	Name string `json:"name"`
}

type SendResult struct {
	Index      int
	Token      string
	Err        error
	Permanent  bool
	ReasonCode string
}

// Send sends a push notification to a device
func (c *Client) Send(ctx context.Context, token string, msg *Message) error {
	accessToken, err := c.getToken(ctx)
	if err != nil {
		return err
	}

	msg.Token = token
	reqBody := &SendRequest{Message: msg}

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", c.baseURL, bytes.NewReader(jsonData))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("FCM API error: %d - %s", resp.StatusCode, string(body))
	}

	var sendResp SendResponse
	if err := json.NewDecoder(resp.Body).Decode(&sendResp); err != nil {
		return fmt.Errorf("failed to decode response: %w", err)
	}

	return nil
}

// SendToMultiple sends to multiple devices. Continues on per-token errors; does not log token values.
func (c *Client) SendToMultiple(ctx context.Context, tokens []string, msg *Message) error {
	_, err := c.SendToMultipleDetailed(ctx, tokens, msg)
	return err
}

func (c *Client) SendToMultipleDetailed(ctx context.Context, tokens []string, msg *Message) ([]SendResult, error) {
	results := make([]SendResult, 0, len(tokens))
	var failed int
	for i, token := range tokens {
		result := SendResult{Index: i, Token: token}
		if err := c.Send(ctx, token, msg); err != nil {
			failed++
			result.Err = err
			result.Permanent, result.ReasonCode = classifySendError(err)
			// Log without token value for security
			log.Printf("[fcm] send failed device_index=%d of %d: %v", i+1, len(tokens), err)
		}
		results = append(results, result)
	}
	if failed > 0 {
		log.Printf("[fcm] sent to %d/%d devices, %d failed", len(tokens)-failed, len(tokens), failed)
		if failed == len(tokens) {
			return results, fmt.Errorf("all %d FCM sends failed", len(tokens))
		}
	}
	return results, nil
}

func classifySendError(err error) (bool, string) {
	if err == nil {
		return false, ""
	}
	msg := strings.ToUpper(err.Error())
	switch {
	case strings.Contains(msg, "UNREGISTERED"),
		strings.Contains(msg, "REGISTRATION-TOKEN-NOT-REGISTERED"),
		strings.Contains(msg, "INVALID REGISTRATION TOKEN"),
		strings.Contains(msg, "SENDERID MISMATCH"):
		return true, "terminal_token"
	default:
		return false, ""
	}
}

// BuildMessage creates a message with proper platform configs.
// Use BuildMessageWithCollapseKey to set a collapse key (e.g. for chat so the same sender replaces previous).
func BuildMessage(title, body string, data map[string]string, priority, imageURL string) *Message {
	return BuildMessageWithCollapseKey(title, body, data, priority, "", imageURL)
}

// truncateToMaxBytes truncates s to at most maxBytes UTF-8 bytes (avoids cutting a rune in half).
func truncateToMaxBytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for len(s) > maxBytes {
		_, size := utf8.DecodeLastRuneInString(s)
		s = s[:len(s)-size]
	}
	return s
}

// BuildMessageWithCollapseKey creates a message and sets collapseKey on Android and apns-collapse-id on iOS.
// When non-empty, the device replaces the previous notification with the same collapse key (e.g. chat:recipientID:senderID).
// Collapse key is truncated to 64 bytes to satisfy APNS apns-collapse-id limit.
func BuildMessageWithCollapseKey(title, body string, data map[string]string, priority, collapseKey, imageURL string) *Message {
	collapseKey = truncateToMaxBytes(collapseKey, maxCollapseKeyBytes)
	title = truncateToMaxBytes(title, maxNotificationTitleBytes)
	body = truncateToMaxBytes(body, maxNotificationBodyBytes)
	msg := &Message{
		Notification: &Notification{
			Title: title,
			Body:  body,
			Image: imageURL,
		},
		Data: data,
	}

	androidPriority := "normal"
	if priority == "high" {
		androidPriority = "high"
	}
	android := &AndroidConfig{
		Priority: androidPriority,
		Data:     data,
	}
	if collapseKey != "" {
		android.CollapseKey = collapseKey
	}
	msg.Android = android

	apsPriority := 5
	if priority == "high" {
		apsPriority = 10
	}
	headers := map[string]string{
		"apns-priority": fmt.Sprintf("%d", apsPriority),
	}
	if collapseKey != "" {
		headers["apns-collapse-id"] = collapseKey
	}
	msg.APNS = &APNSConfig{
		Headers: headers,
		Payload: &APNSPayload{
			Aps: &Aps{
				Alert: &Alert{
					Title: title,
					Body:  body,
				},
				Sound:    "default",
				Priority: apsPriority,
			},
		},
	}

	return msg
}
