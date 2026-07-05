// Package sms sends transactional SMS via the 2Factor.in R1 API. It is a
// port of the vihi-comms-service (Node) sms.service: same template registry,
// same OTP autofill body (byte-for-byte), same form fields.
package sms

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
)

// appHashPattern mirrors the Node validation: exactly 11 non-whitespace chars.
var appHashPattern = regexp.MustCompile(`^\S{11}$`)

var otpPattern = regexp.MustCompile(`^\d{6}$`)

// templateConfig mirrors smsTemplates in templates.config.ts.
type templateConfig struct {
	// file is the 2Factor sender-ID fallback used when SenderID is empty.
	file  string
	isOtp bool
}

var smsTemplates = map[string]templateConfig{
	"NEOSENTH_OTP": {file: "NEOSNT", isOtp: true},
}

// Config holds 2Factor settings.
type Config struct {
	APIKey   string
	R1URL    string
	Module   string
	SenderID string
	PEID     string
	CTID     string
	// DefaultAppHash is the Android SMS Retriever app hash appended to OTP
	// bodies when the command doesn't carry one.
	DefaultAppHash string
	// AllowedAppHashes is the allowlist (always contains DefaultAppHash).
	AllowedAppHashes map[string]bool
	Mock             bool
	HTTPTimeout      time.Duration
}

// Message is an SMS command decoded from the NATS payload.
type Message struct {
	MessageID    string
	Recipient    string
	TemplateName string
	Data         map[string]any
}

// Sender posts transactional SMS to the 2Factor R1 endpoint.
type Sender struct {
	cfg    Config
	client *http.Client
}

// NewSender validates the configuration (mirroring the Node constructor) and
// returns a Sender. No network calls are made here.
func NewSender(cfg Config) (*Sender, error) {
	if cfg.R1URL == "" {
		cfg.R1URL = "https://2factor.in/API/R1/"
	}
	if cfg.Module == "" {
		cfg.Module = "TRANS_SMS"
	}
	if cfg.SenderID == "" {
		cfg.SenderID = "NEOSNT"
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 10 * time.Second
	}
	if cfg.DefaultAppHash == "" && cfg.Mock {
		// Placeholder must be FORMAT-valid (11 chars): mock still runs the
		// full validation pipeline (see Send).
		cfg.DefaultAppHash = "MOCKHASH123"
	}
	if !cfg.Mock {
		if strings.TrimSpace(cfg.APIKey) == "" {
			return nil, fmt.Errorf("TWO_FACTOR_API_KEY is required")
		}
		if strings.TrimSpace(cfg.PEID) == "" {
			return nil, fmt.Errorf("TWO_FACTOR_PEID is required")
		}
		if strings.TrimSpace(cfg.CTID) == "" {
			return nil, fmt.Errorf("TWO_FACTOR_CTID is required")
		}
		if cfg.DefaultAppHash == "" {
			return nil, fmt.Errorf("SMS_RETRIEVER_APP_HASH is required")
		}
		if !appHashPattern.MatchString(cfg.DefaultAppHash) {
			return nil, fmt.Errorf("SMS_RETRIEVER_APP_HASH must be an 11-character Android SMS Retriever app hash")
		}
		for hash := range cfg.AllowedAppHashes {
			if !appHashPattern.MatchString(hash) {
				return nil, fmt.Errorf("SMS_RETRIEVER_ALLOWED_APP_HASHES must contain 11-character Android SMS Retriever app hashes")
			}
		}
	}
	if cfg.AllowedAppHashes == nil {
		cfg.AllowedAppHashes = map[string]bool{}
	}
	cfg.AllowedAppHashes[cfg.DefaultAppHash] = true
	return &Sender{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.HTTPTimeout},
	}, nil
}

// BuildOTPMessage builds the fixed cross-platform OTP autofill body. It must
// stay byte-identical to the Node buildOtpAutofillMessage (the trailing
// "@neosenth.com #<otp>" line is the iOS domain-bound / Android SMS Retriever
// contract).
func BuildOTPMessage(otp, appHash string) string {
	return fmt.Sprintf(
		"Use %s as one-time password to verify your mobile number with Neosenth.\n%s\n@neosenth.com #%s",
		otp, appHash, otp,
	)
}

// Send validates and delivers the SMS command. Validation errors are
// permanent; transport errors carry the 2Factor response snippet in details.
//
// MOCK mode still fully validates and renders (template name, required vars,
// 6-digit OTP, app-hash FORMAT) and skips ONLY the network call. This is a
// deliberate deviation from the Node comms-service (which short-circuited
// before validation in mock): validating in mock is strictly safer for
// staging. The one mock relaxation: the app-hash ALLOWLIST check is skipped
// (any FORMAT-valid hash is accepted), so staging builds with their own app
// hash don't need the production allowlist.
func (s *Sender) Send(ctx context.Context, msg Message) error {
	var validationErrors []string
	if strings.TrimSpace(msg.Recipient) == "" {
		validationErrors = append(validationErrors, "phone number is required")
	}
	if strings.TrimSpace(msg.TemplateName) == "" {
		validationErrors = append(validationErrors, "sms template name is required")
	}
	if len(validationErrors) > 0 {
		return comms.PermanentDetailed(
			map[string]any{"errorType": "validation_error", "validationErrors": validationErrors},
			"sms command validation failed: %s", strings.Join(validationErrors, "; "),
		)
	}
	tmpl, ok := smsTemplates[msg.TemplateName]
	if !ok {
		return comms.PermanentDetailed(
			map[string]any{"errorType": "template_error", "validTemplates": validTemplateNames()},
			"invalid sms template name: %q (valid: %s)", msg.TemplateName, validTemplateNames(),
		)
	}

	var body string
	if tmpl.isOtp {
		otp := stringValue(msg.Data["otp"])
		if otp == "" {
			return comms.PermanentDetailed(
				map[string]any{"errorType": "template_error", "missingVariables": []string{"otp"}},
				"otp is required for OTP template %q", msg.TemplateName,
			)
		}
		if !otpPattern.MatchString(otp) {
			return comms.PermanentDetailed(
				map[string]any{"errorType": "validation_error", "validationErrors": []string{"otp must be a 6-digit code"}},
				"otp must be a 6-digit code for OTP template %q", msg.TemplateName,
			)
		}
		appHash := strings.TrimSpace(stringValue(msg.Data["androidSmsRetrieverAppHash"]))
		if appHash == "" {
			appHash = s.cfg.DefaultAppHash
		}
		if !appHashPattern.MatchString(appHash) {
			return comms.PermanentDetailed(
				map[string]any{"errorType": "validation_error", "validationErrors": []string{"android SMS Retriever app hash must be 11 non-whitespace characters"}},
				"android SMS Retriever app hash is malformed for OTP template %q", msg.TemplateName,
			)
		}
		// Allowlist is enforced only for real sends; mock accepts any
		// format-valid hash (see doc comment).
		if !s.cfg.Mock && !s.cfg.AllowedAppHashes[appHash] {
			return comms.PermanentDetailed(
				map[string]any{"errorType": "validation_error", "validationErrors": []string{"android SMS Retriever app hash is not allowlisted"}},
				"android SMS Retriever app hash is not allowlisted for OTP template %q", msg.TemplateName,
			)
		}
		body = BuildOTPMessage(otp, appHash)
	} else {
		body = stringValue(msg.Data["message"])
		if body == "" {
			return comms.PermanentDetailed(
				map[string]any{"errorType": "template_error", "missingVariables": []string{"message"}},
				"message content is required for transactional SMS template %q", msg.TemplateName,
			)
		}
	}

	if s.cfg.Mock {
		log.Printf("[sms] MOCK send recipient=%s template=%s messageId=%s", msg.Recipient, msg.TemplateName, msg.MessageID)
		return nil
	}

	// 2Factor expects the phone number without a leading +.
	phone := strings.Replace(msg.Recipient, "+", "", 1)
	from := s.cfg.SenderID
	if from == "" {
		from = tmpl.file
	}
	if err := s.postTransactionalSMS(ctx, phone, from, body); err != nil {
		return err
	}
	log.Printf("[sms] sent recipient=%s template=%s messageId=%s", msg.Recipient, msg.TemplateName, msg.MessageID)
	return nil
}

// twoFactorResponse is the R1 API response shape.
type twoFactorResponse struct {
	Status  string `json:"Status"`
	Details string `json:"Details"`
}

// postTransactionalSMS posts the exact URL-encoded form the Node service sent.
func (s *Sender) postTransactionalSMS(ctx context.Context, phone, from, message string) error {
	form := url.Values{}
	form.Set("module", s.cfg.Module)
	form.Set("apikey", s.cfg.APIKey)
	form.Set("to", phone)
	form.Set("from", from)
	form.Set("msg", message)
	form.Set("peid", s.cfg.PEID)
	form.Set("ctid", s.cfg.CTID)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.R1URL, strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("build 2factor request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.client.Do(req)
	if err != nil {
		return comms.WithDetails(
			fmt.Errorf("2factor request: %w", err),
			map[string]any{"errorType": "two_factor_error"},
		)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return comms.WithDetails(
			fmt.Errorf("read 2factor response: %w", err),
			map[string]any{"errorType": "two_factor_error"},
		)
	}
	snippet := responseSnippet(raw)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return comms.WithDetails(
			fmt.Errorf("2factor returned HTTP %d: %s", resp.StatusCode, snippet),
			map[string]any{"errorType": "two_factor_error", "httpStatus": resp.StatusCode, "responseBody": snippet},
		)
	}
	var parsed twoFactorResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return comms.WithDetails(
			fmt.Errorf("parse 2factor response: %w (body: %s)", err, snippet),
			map[string]any{"errorType": "two_factor_error", "responseBody": snippet},
		)
	}
	if parsed.Status != "Success" {
		return comms.WithDetails(
			fmt.Errorf("2factor send failed: status=%s details=%s", parsed.Status, parsed.Details),
			map[string]any{"errorType": "two_factor_error", "responseBody": snippet},
		)
	}
	return nil
}

// responseSnippet trims and caps the 2Factor response body for error
// messages and DLQ details.
func responseSnippet(raw []byte) string {
	const maxSnippet = 512
	s := strings.TrimSpace(string(raw))
	if len(s) > maxSnippet {
		s = s[:maxSnippet] + "…"
	}
	return s
}

func validTemplateNames() string {
	names := make([]string, 0, len(smsTemplates))
	for name := range smsTemplates {
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

func stringValue(v any) string {
	switch value := v.(type) {
	case nil:
		return ""
	case string:
		return value
	default:
		return fmt.Sprint(value)
	}
}
