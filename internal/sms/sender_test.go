package sms

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
)

const testAppHash = "AbCdEfGhIjK"

func newTestSender(t *testing.T, mutate func(*Config)) *Sender {
	t.Helper()
	cfg := Config{
		APIKey:         "test-api-key",
		Module:         "TRANS_SMS",
		SenderID:       "NEOSNT",
		PEID:           "1201176501431605595",
		CTID:           "1207177740894917588",
		DefaultAppHash: testAppHash,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	sender, err := NewSender(cfg)
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender
}

// TestBuildOTPMessageByteExact pins the body to the Node
// buildOtpAutofillMessage output byte-for-byte (Android SMS Retriever +
// iOS domain-bound autofill contract).
func TestBuildOTPMessageByteExact(t *testing.T) {
	got := BuildOTPMessage("482913", testAppHash)
	want := "Use 482913 as one-time password to verify your mobile number with Neosenth.\n" +
		testAppHash + "\n" +
		"@neosenth.com #482913"
	if got != want {
		t.Errorf("OTP body mismatch:\n got: %q\nwant: %q", got, want)
	}
}

func TestNewSenderAppHashValidation(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:   "valid 11-char hash",
			mutate: nil,
		},
		{
			name:    "missing hash",
			mutate:  func(c *Config) { c.DefaultAppHash = "" },
			wantErr: "SMS_RETRIEVER_APP_HASH is required",
		},
		{
			name:    "too short",
			mutate:  func(c *Config) { c.DefaultAppHash = "SHORT" },
			wantErr: "11-character",
		},
		{
			name:    "too long",
			mutate:  func(c *Config) { c.DefaultAppHash = "TwelveChars!" },
			wantErr: "11-character",
		},
		{
			name:    "contains whitespace",
			mutate:  func(c *Config) { c.DefaultAppHash = "AbCd EfGhIj" },
			wantErr: "11-character",
		},
		{
			name:    "invalid allowlist entry",
			mutate:  func(c *Config) { c.AllowedAppHashes = map[string]bool{"bad": true} },
			wantErr: "SMS_RETRIEVER_ALLOWED_APP_HASHES",
		},
		{
			name:    "missing api key",
			mutate:  func(c *Config) { c.APIKey = "" },
			wantErr: "TWO_FACTOR_API_KEY",
		},
		{
			name:    "missing peid",
			mutate:  func(c *Config) { c.PEID = "" },
			wantErr: "TWO_FACTOR_PEID",
		},
		{
			name:    "missing ctid",
			mutate:  func(c *Config) { c.CTID = "" },
			wantErr: "TWO_FACTOR_CTID",
		},
		{
			name:   "mock mode skips credential validation",
			mutate: func(c *Config) { c.Mock = true; c.APIKey = ""; c.PEID = ""; c.CTID = ""; c.DefaultAppHash = "" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{
				APIKey:         "key",
				PEID:           "peid",
				CTID:           "ctid",
				DefaultAppHash: testAppHash,
			}
			if tt.mutate != nil {
				tt.mutate(&cfg)
			}
			_, err := NewSender(cfg)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("NewSender: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("NewSender error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestSendValidation(t *testing.T) {
	tests := []struct {
		name    string
		msg     Message
		wantErr string
	}{
		{
			name:    "missing recipient",
			msg:     Message{TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "123456"}},
			wantErr: "phone number is required",
		},
		{
			name:    "missing template name",
			msg:     Message{Recipient: "+916302982475", Data: map[string]any{"otp": "123456"}},
			wantErr: "template name is required",
		},
		{
			name:    "unknown template",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NOPE", Data: map[string]any{"otp": "123456"}},
			wantErr: "invalid sms template name",
		},
		{
			name:    "missing otp",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NEOSENTH_OTP", Data: map[string]any{}},
			wantErr: "otp is required",
		},
		{
			name:    "non 6-digit otp",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "12345"}},
			wantErr: "6-digit",
		},
		{
			name: "non-allowlisted app hash",
			msg: Message{
				Recipient:    "+916302982475",
				TemplateName: "NEOSENTH_OTP",
				Data:         map[string]any{"otp": "123456", "androidSmsRetrieverAppHash": "XxXxXxXxXxX"},
			},
			wantErr: "not allowlisted",
		},
	}

	sender := newTestSender(t, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := sender.Send(context.Background(), tt.msg)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !comms.IsPermanent(err) {
				t.Errorf("expected permanent error, got %v", err)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestSendAllowlistedRequestedHashAccepted(t *testing.T) {
	const secondHash = "ZzZzZzZzZzZ"
	var gotForm map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("ParseForm: %v", err)
		}
		gotForm = map[string]string{}
		for key := range r.PostForm {
			gotForm[key] = r.PostForm.Get(key)
		}
		w.Write([]byte(`{"Status":"Success","Details":"msg-1"}`))
	}))
	defer server.Close()

	sender := newTestSender(t, func(c *Config) {
		c.R1URL = server.URL
		c.AllowedAppHashes = map[string]bool{secondHash: true}
	})
	err := sender.Send(context.Background(), Message{
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "123456", "androidSmsRetrieverAppHash": secondHash},
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if !strings.Contains(gotForm["msg"], secondHash) {
		t.Errorf("msg should carry requested allowlisted hash, got %q", gotForm["msg"])
	}
}

// TestSendPostsExactForm verifies the URL-encoded form fields match the Node
// sendTransactionalSms payload exactly.
func TestSendPostsExactForm(t *testing.T) {
	var gotContentType string
	var gotForm map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		if err := r.ParseForm(); err != nil {
			t.Errorf("ParseForm: %v", err)
		}
		gotForm = map[string]string{}
		for key := range r.PostForm {
			gotForm[key] = r.PostForm.Get(key)
		}
		w.Write([]byte(`{"Status":"Success","Details":"msg-1"}`))
	}))
	defer server.Close()

	sender := newTestSender(t, func(c *Config) { c.R1URL = server.URL })
	err := sender.Send(context.Background(), Message{
		MessageID:    "m-1",
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "482913"},
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if gotContentType != "application/x-www-form-urlencoded" {
		t.Errorf("Content-Type = %q", gotContentType)
	}
	want := map[string]string{
		"module": "TRANS_SMS",
		"apikey": "test-api-key",
		"to":     "916302982475", // leading + stripped
		"from":   "NEOSNT",
		"msg":    BuildOTPMessage("482913", testAppHash),
		"peid":   "1201176501431605595",
		"ctid":   "1207177740894917588",
	}
	if len(gotForm) != len(want) {
		t.Errorf("form has %d fields, want %d: %v", len(gotForm), len(want), gotForm)
	}
	for key, wantValue := range want {
		if gotForm[key] != wantValue {
			t.Errorf("form[%q] = %q, want %q", key, gotForm[key], wantValue)
		}
	}
}

func TestSendNonSuccessStatusIsError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"Status":"Error","Details":"Invalid API Key"}`))
	}))
	defer server.Close()

	sender := newTestSender(t, func(c *Config) { c.R1URL = server.URL })
	err := sender.Send(context.Background(), Message{
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "482913"},
	})
	if err == nil {
		t.Fatal("expected error for non-Success status")
	}
	if comms.IsPermanent(err) {
		t.Errorf("API failure should be retryable, got permanent: %v", err)
	}
}

func TestSendMockShortCircuits(t *testing.T) {
	sender := newTestSender(t, func(c *Config) {
		c.Mock = true
		c.R1URL = "http://sms.invalid" // must never be dialed
	})
	err := sender.Send(context.Background(), Message{
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "123456"},
	})
	if err != nil {
		t.Fatalf("mock send should succeed without network, got %v", err)
	}
}

// TestSendMockStillValidates: MOCK skips only the network call — template
// name, required vars, 6-digit OTP and app-hash FORMAT are still enforced
// (deliberate deviation from Node, which skipped validation in mock). The
// one relaxation: the app-hash ALLOWLIST check is skipped in mock.
func TestSendMockStillValidates(t *testing.T) {
	sender := newTestSender(t, func(c *Config) {
		c.Mock = true
		c.R1URL = "http://sms.invalid" // must never be dialed
	})

	failing := []struct {
		name    string
		msg     Message
		wantErr string
	}{
		{
			name:    "unknown template",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NOPE", Data: map[string]any{"otp": "123456"}},
			wantErr: "invalid sms template name",
		},
		{
			name:    "missing otp",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NEOSENTH_OTP", Data: map[string]any{}},
			wantErr: "otp is required",
		},
		{
			name:    "non 6-digit otp",
			msg:     Message{Recipient: "+916302982475", TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "12"}},
			wantErr: "6-digit",
		},
		{
			name: "malformed app hash",
			msg: Message{
				Recipient:    "+916302982475",
				TemplateName: "NEOSENTH_OTP",
				Data:         map[string]any{"otp": "123456", "androidSmsRetrieverAppHash": "bad"},
			},
			wantErr: "malformed",
		},
	}
	for _, tt := range failing {
		t.Run(tt.name, func(t *testing.T) {
			err := sender.Send(context.Background(), tt.msg)
			if err == nil {
				t.Fatal("mock must still validate, got nil error")
			}
			if !comms.IsPermanent(err) {
				t.Errorf("expected permanent error, got %v", err)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}

	// Format-valid but NOT allowlisted: accepted in mock (allowlist skipped).
	err := sender.Send(context.Background(), Message{
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "123456", "androidSmsRetrieverAppHash": "XxXxXxXxXxX"},
	})
	if err != nil {
		t.Errorf("mock must skip the allowlist check for format-valid hashes, got %v", err)
	}
}

// TestSendFailureCarriesResponseSnippet: 2Factor failures attach the response
// body snippet as DLQ details.
func TestSendFailureCarriesResponseSnippet(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"Status":"Error","Details":"Invalid API Key"}`))
	}))
	defer server.Close()

	sender := newTestSender(t, func(c *Config) { c.R1URL = server.URL })
	err := sender.Send(context.Background(), Message{
		Recipient:    "+916302982475",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "482913"},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	details := comms.ErrorDetails(err)
	if details == nil {
		t.Fatal("expected details on 2Factor failure")
	}
	if details["errorType"] != "two_factor_error" {
		t.Errorf("errorType = %v", details["errorType"])
	}
	body, _ := details["responseBody"].(string)
	if !strings.Contains(body, "Invalid API Key") {
		t.Errorf("responseBody = %q, want snippet with 2Factor details", body)
	}
}
