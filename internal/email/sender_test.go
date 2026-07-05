package email

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/smtp"
	"strconv"
	"strings"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
)

func newTestSender(t *testing.T, cfg Config) *Sender {
	t.Helper()
	sender, err := NewSender(cfg)
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender
}

func TestRenderTemplates(t *testing.T) {
	sender := newTestSender(t, Config{Host: "smtp.example.com", Port: 2525})

	tests := []struct {
		name         string
		templateName string
		data         map[string]any
		wantContains []string
		wantAbsent   []string
	}{
		{
			name:         "OTP with all variables",
			templateName: "NEOSENTH_OTP",
			data: map[string]any{
				"otp":           "482913",
				"userName":      "Asha",
				"companyName":   "NEOSENTH",
				"expiryMinutes": float64(15),
			},
			wantContains: []string{
				"482913",
				"Hello Asha,",
				"This code will expire in 15 minutes",
				"© NEOSENTH. All rights reserved.",
				"Never share this OTP with anyone",
			},
		},
		{
			name:         "OTP defaults expiry and company",
			templateName: "NEOSENTH_OTP",
			data:         map[string]any{"otp": "123456"},
			wantContains: []string{
				"123456",
				"This code will expire in 10 minutes",
				"<h1>NEOSENTH</h1>",
			},
			wantAbsent: []string{"Hello ,"},
		},
		{
			name:         "welcome with verification link",
			templateName: "NEOSENTH_WELCOME",
			data: map[string]any{
				"userName":         "Ravi",
				"verificationLink": "https://neosenth.com/verify?token=abc",
			},
			wantContains: []string{
				"Hi Ravi!",
				"Welcome to NEOSENTH!",
				`href="https://neosenth.com/verify?token=abc"`,
				"Verify Your Email",
			},
		},
		{
			name:         "welcome without verification link omits button",
			templateName: "NEOSENTH_WELCOME",
			data:         map[string]any{"userName": "Ravi"},
			wantContains: []string{"Hi Ravi!"},
			wantAbsent:   []string{"Verify Your Email"},
		},
		{
			name:         "password reset with link and expiry",
			templateName: "NEOSENTH_PASSWORD_RESET",
			data: map[string]any{
				"userName":      "Meera",
				"resetLink":     "https://neosenth.com/reset?token=xyz",
				"expiryMinutes": float64(30),
			},
			wantContains: []string{
				"Hello Meera,",
				`href="https://neosenth.com/reset?token=xyz"`,
				"Reset Password",
				"This link will expire in 30 minutes",
			},
			wantAbsent: []string{"Your reset code:"},
		},
		{
			name:         "password reset with otp instead of link",
			templateName: "NEOSENTH_PASSWORD_RESET",
			data: map[string]any{
				"userName": "Meera",
				"otp":      "998877",
			},
			wantContains: []string{"Your reset code:", "998877"},
			wantAbsent:   []string{"Reset Password"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			html, err := sender.Render(tt.templateName, tt.data)
			if err != nil {
				t.Fatalf("Render: %v", err)
			}
			for _, want := range tt.wantContains {
				if !strings.Contains(html, want) {
					t.Errorf("rendered %s missing %q", tt.templateName, want)
				}
			}
			for _, absent := range tt.wantAbsent {
				if strings.Contains(html, absent) {
					t.Errorf("rendered %s unexpectedly contains %q", tt.templateName, absent)
				}
			}
		})
	}
}

func TestRenderErrors(t *testing.T) {
	sender := newTestSender(t, Config{Host: "smtp.example.com", Port: 2525})

	tests := []struct {
		name         string
		templateName string
		data         map[string]any
	}{
		{name: "unknown template", templateName: "UNKNOWN_TEMPLATE", data: map[string]any{"otp": "123456"}},
		{name: "OTP missing otp", templateName: "NEOSENTH_OTP", data: map[string]any{}},
		{name: "OTP empty otp", templateName: "NEOSENTH_OTP", data: map[string]any{"otp": "  "}},
		{name: "welcome missing userName", templateName: "NEOSENTH_WELCOME", data: map[string]any{}},
		{name: "password reset missing userName", templateName: "NEOSENTH_PASSWORD_RESET", data: map[string]any{"otp": "123456"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := sender.Render(tt.templateName, tt.data)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !comms.IsPermanent(err) {
				t.Errorf("expected permanent error, got %v", err)
			}
		})
	}
}

func TestSendValidation(t *testing.T) {
	sender := newTestSender(t, Config{Host: "smtp.example.com", Port: 2525})

	tests := []struct {
		name string
		msg  Message
	}{
		{name: "missing recipient", msg: Message{Subject: "S", TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "123456"}}},
		{name: "missing subject", msg: Message{Recipient: "a@b.com", TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "123456"}}},
		{name: "missing template name", msg: Message{Recipient: "a@b.com", Subject: "S", Data: map[string]any{"otp": "123456"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := sender.Send(context.Background(), tt.msg)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !comms.IsPermanent(err) {
				t.Errorf("expected permanent error, got %v", err)
			}
		})
	}
}

func TestSendMockShortCircuits(t *testing.T) {
	// Host points at nothing routable; MOCK must skip the network call.
	sender := newTestSender(t, Config{Host: "smtp.invalid", Port: 1, Mock: true})
	err := sender.Send(context.Background(), Message{
		Recipient:    "user@example.com",
		Subject:      "Your OTP",
		TemplateName: "NEOSENTH_OTP",
		Data:         map[string]any{"otp": "123456"},
	})
	if err != nil {
		t.Fatalf("mock send should succeed without network, got %v", err)
	}
}

// TestSendMockStillValidates: MOCK skips only the network call — template
// name and required variables are still enforced (deliberate deviation from
// Node, which skipped validation in mock).
func TestSendMockStillValidates(t *testing.T) {
	sender := newTestSender(t, Config{Host: "smtp.invalid", Port: 1, Mock: true})

	tests := []struct {
		name string
		msg  Message
	}{
		{
			name: "unknown template",
			msg:  Message{Recipient: "a@b.com", Subject: "S", TemplateName: "NOPE", Data: map[string]any{"otp": "123456"}},
		},
		{
			name: "missing required variable",
			msg:  Message{Recipient: "a@b.com", Subject: "S", TemplateName: "NEOSENTH_OTP", Data: map[string]any{}},
		},
		{
			name: "missing recipient",
			msg:  Message{Subject: "S", TemplateName: "NEOSENTH_OTP", Data: map[string]any{"otp": "123456"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := sender.Send(context.Background(), tt.msg)
			if err == nil {
				t.Fatal("mock must still validate, got nil error")
			}
			if !comms.IsPermanent(err) {
				t.Errorf("expected permanent error, got %v", err)
			}
		})
	}
}

// TestLoginAuthRefusesPlaintext mirrors net/smtp PlainAuth: LOGIN must never
// send credentials over an unencrypted connection.
func TestLoginAuthRefusesPlaintext(t *testing.T) {
	auth := &loginAuth{user: "u", password: "p"}

	if _, _, err := auth.Start(&smtp.ServerInfo{Name: "smtp.example.com", TLS: false}); err == nil {
		t.Fatal("LOGIN auth must refuse an unencrypted connection")
	}
	proto, _, err := auth.Start(&smtp.ServerInfo{Name: "smtp.example.com", TLS: true})
	if err != nil {
		t.Fatalf("LOGIN auth over TLS: %v", err)
	}
	if proto != "LOGIN" {
		t.Errorf("proto = %q, want LOGIN", proto)
	}
}

// TestSendDeadline verifies the overall SMTP session deadline: default 30s,
// tightened by a sooner context deadline.
func TestSendDeadline(t *testing.T) {
	now := time.Date(2026, 7, 5, 10, 0, 0, 0, time.UTC)

	if got := sendDeadline(context.Background(), now); !got.Equal(now.Add(defaultSendTimeout)) {
		t.Errorf("no ctx deadline: got %v, want %v", got, now.Add(defaultSendTimeout))
	}

	sooner := now.Add(5 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), sooner)
	defer cancel()
	if got := sendDeadline(ctx, now); !got.Equal(sooner) {
		t.Errorf("sooner ctx deadline: got %v, want %v", got, sooner)
	}

	later := now.Add(10 * time.Minute)
	ctx2, cancel2 := context.WithDeadline(context.Background(), later)
	defer cancel2()
	if got := sendDeadline(ctx2, now); !got.Equal(now.Add(defaultSendTimeout)) {
		t.Errorf("later ctx deadline: got %v, want default %v", got, now.Add(defaultSendTimeout))
	}
}

// TestDeliverRefusesWithoutSTARTTLS: with SMTP_SECURE=false and a server
// that does not advertise STARTTLS, the send must fail before any AUTH or
// mail submission (no plaintext session ever).
func TestDeliverRefusesWithoutSTARTTLS(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var sawAuthOrMail bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprintf(conn, "220 fake ESMTP\r\n")
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			line := scanner.Text()
			upper := strings.ToUpper(line)
			switch {
			case strings.HasPrefix(upper, "EHLO"):
				// No STARTTLS in the extension list.
				fmt.Fprintf(conn, "250-fake\r\n250 AUTH PLAIN LOGIN\r\n")
			case strings.HasPrefix(upper, "HELO"):
				fmt.Fprintf(conn, "250 fake\r\n")
			case strings.HasPrefix(upper, "AUTH"), strings.HasPrefix(upper, "MAIL"):
				sawAuthOrMail = true
				fmt.Fprintf(conn, "250 OK\r\n")
			case strings.HasPrefix(upper, "QUIT"):
				fmt.Fprintf(conn, "221 bye\r\n")
				return
			default:
				fmt.Fprintf(conn, "250 OK\r\n")
			}
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	sender := newTestSender(t, Config{Host: host, Port: port, Secure: false, User: "u", Password: "p"})

	err = sender.deliver(context.Background(), "from@x.com", "to@x.com", []byte("body"))
	if err == nil {
		t.Fatal("deliver must fail when the server does not advertise STARTTLS")
	}
	if !strings.Contains(err.Error(), "STARTTLS") {
		t.Errorf("error = %v, want STARTTLS refusal", err)
	}
	ln.Close()
	<-done
	if sawAuthOrMail {
		t.Error("client must not AUTH or MAIL over a plaintext session")
	}
}

func TestBuildFromPrecedence(t *testing.T) {
	sender := newTestSender(t, Config{Host: "smtp.example.com", Port: 2525, From: "no-reply@neosenth.com"})

	tests := []struct {
		name       string
		msg        Message
		wantHeader string
		wantAddr   string
	}{
		{
			name:       "fromName and fromEmail",
			msg:        Message{FromName: "Neosenth", FromEmail: "hello@neosenth.com"},
			wantHeader: `"Neosenth" <hello@neosenth.com>`,
			wantAddr:   "hello@neosenth.com",
		},
		{
			name:       "fromEmail only",
			msg:        Message{FromEmail: "hello@neosenth.com"},
			wantHeader: "hello@neosenth.com",
			wantAddr:   "hello@neosenth.com",
		},
		{
			name:       "config fallback",
			msg:        Message{},
			wantHeader: "no-reply@neosenth.com",
			wantAddr:   "no-reply@neosenth.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header, addr, err := sender.buildFrom(tt.msg)
			if err != nil {
				t.Fatalf("buildFrom: %v", err)
			}
			if header != tt.wantHeader {
				t.Errorf("header = %q, want %q", header, tt.wantHeader)
			}
			if addr != tt.wantAddr {
				t.Errorf("addr = %q, want %q", addr, tt.wantAddr)
			}
		})
	}
}
