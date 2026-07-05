// Package email sends templated HTML emails over SMTP. It is a port of the
// vihi-comms-service (Node) email.service + template.service: same template
// names, same variable substitutions, same from-address precedence.
//
// Unlike the Node version, the SMTP connection is NOT verified at startup —
// we connect lazily per send. The Node constructor's verify() call made the
// service crashloop on expired certificates; do not reintroduce it.
package email

import (
	"context"
	"crypto/tls"
	"embed"
	"encoding/base64"
	"errors"
	"fmt"
	"html/template"
	"log"
	"mime"
	"net"
	"net/mail"
	"net/smtp"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
)

// defaultSendTimeout bounds one whole SMTP session (dial-to-quit) when the
// caller's context carries no sooner deadline. A stalled server must never
// wedge the consumer goroutine.
const defaultSendTimeout = 30 * time.Second

//go:embed templates/*.html
var templateFS embed.FS

// templateFiles maps template names (as used in NATS messages) to embedded files.
var templateFiles = map[string]string{
	"NEOSENTH_OTP":            "templates/NEOSENTH_OTP.html",
	"NEOSENTH_WELCOME":        "templates/NEOSENTH_WELCOME.html",
	"NEOSENTH_PASSWORD_RESET": "templates/NEOSENTH_PASSWORD_RESET.html",
}

// requiredVariables mirrors templates.config.ts (required, non-defaulted variables).
var requiredVariables = map[string][]string{
	"NEOSENTH_OTP":            {"otp"},
	"NEOSENTH_WELCOME":        {"userName"},
	"NEOSENTH_PASSWORD_RESET": {"userName"},
}

// Config holds SMTP settings.
type Config struct {
	Host string
	Port int
	// Secure selects implicit TLS (port 465). When false (587/2525) the
	// sender upgrades via STARTTLS when the server advertises it.
	Secure             bool
	User               string
	Password           string
	From               string
	InsecureSkipVerify bool
	Mock               bool
	DialTimeout        time.Duration
}

// Message is an email command decoded from the NATS payload.
type Message struct {
	MessageID    string
	Recipient    string
	Subject      string
	FromName     string
	FromEmail    string
	TemplateName string
	Data         map[string]any
}

// Sender renders templates and delivers mail over SMTP.
type Sender struct {
	cfg       Config
	templates map[string]*template.Template
}

// NewSender parses the embedded templates and returns a Sender. No network
// connection is made here (deliberately — see package comment).
func NewSender(cfg Config) (*Sender, error) {
	if cfg.From == "" {
		cfg.From = "noreply@neosenth.com"
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	templates := make(map[string]*template.Template, len(templateFiles))
	for name, file := range templateFiles {
		tmpl, err := template.ParseFS(templateFS, file)
		if err != nil {
			return nil, fmt.Errorf("parse email template %s: %w", name, err)
		}
		templates[name] = tmpl
	}
	return &Sender{cfg: cfg, templates: templates}, nil
}

// ValidTemplateNames returns the known template names (sorted per map order is fine for errors).
func (s *Sender) ValidTemplateNames() []string {
	names := make([]string, 0, len(s.templates))
	for name := range templateFiles {
		names = append(names, name)
	}
	return names
}

// Render renders templateName with data, applying the same defaults as the
// Node template.service (companyName=NEOSENTH, expiryMinutes=10).
func (s *Sender) Render(templateName string, data map[string]any) (string, error) {
	tmpl, ok := s.templates[templateName]
	if !ok {
		return "", comms.PermanentDetailed(
			map[string]any{"errorType": "template_error", "validTemplates": s.ValidTemplateNames()},
			"invalid email template name: %q (valid: %s)",
			templateName, strings.Join(s.ValidTemplateNames(), ", "),
		)
	}
	var missingVars []string
	for _, required := range requiredVariables[templateName] {
		if !hasValue(data[required]) {
			missingVars = append(missingVars, required)
		}
	}
	if len(missingVars) > 0 {
		return "", comms.PermanentDetailed(
			map[string]any{"errorType": "template_error", "missingVariables": missingVars},
			"email template %q validation failed: required variables missing: %s",
			templateName, strings.Join(missingVars, ", "),
		)
	}
	merged := map[string]any{
		"companyName":   "NEOSENTH",
		"expiryMinutes": 10,
	}
	for k, v := range data {
		if v == nil {
			continue
		}
		merged[k] = v
	}
	var out strings.Builder
	if err := tmpl.Execute(&out, merged); err != nil {
		return "", comms.Permanent("render email template %q: %v", templateName, err)
	}
	return out.String(), nil
}

// Send renders and delivers the message. Validation and template errors are
// permanent; transport errors carry errorType=smtp_error details.
//
// MOCK mode still fully validates and renders and skips ONLY the network
// call. This is a deliberate deviation from the Node comms-service (which
// short-circuited before validation in mock): validating in mock is strictly
// safer for staging, catching bad payloads before they reach production.
func (s *Sender) Send(ctx context.Context, msg Message) error {
	var validationErrors []string
	if strings.TrimSpace(msg.Recipient) == "" {
		validationErrors = append(validationErrors, "recipient email is required")
	}
	if strings.TrimSpace(msg.Subject) == "" {
		validationErrors = append(validationErrors, "email subject is required")
	}
	if strings.TrimSpace(msg.TemplateName) == "" {
		validationErrors = append(validationErrors, "email template name is required")
	}
	if len(validationErrors) > 0 {
		return comms.PermanentDetailed(
			map[string]any{"errorType": "validation_error", "validationErrors": validationErrors},
			"email command validation failed: %s", strings.Join(validationErrors, "; "),
		)
	}

	html, err := s.Render(msg.TemplateName, msg.Data)
	if err != nil {
		return err
	}

	fromHeader, fromAddr, err := s.buildFrom(msg)
	if err != nil {
		return err
	}

	if s.cfg.Mock {
		log.Printf("[email] MOCK send recipient=%s subject=%q template=%s messageId=%s",
			msg.Recipient, msg.Subject, msg.TemplateName, msg.MessageID)
		return nil
	}

	payload := buildMIMEMessage(fromHeader, msg.Recipient, msg.Subject, html)
	if err := s.deliver(ctx, fromAddr, msg.Recipient, payload); err != nil {
		return comms.WithDetails(
			fmt.Errorf("send email to %s: %w", msg.Recipient, err),
			map[string]any{"errorType": "smtp_error"},
		)
	}
	log.Printf("[email] sent recipient=%s template=%s messageId=%s", msg.Recipient, msg.TemplateName, msg.MessageID)
	return nil
}

// buildFrom mirrors the Node buildFromAddress precedence:
// fromName+fromEmail > fromEmail > SMTP_FROM. Returns the header value and
// the bare envelope address.
func (s *Sender) buildFrom(msg Message) (header string, addr string, err error) {
	switch {
	case msg.FromName != "" && msg.FromEmail != "":
		header = (&mail.Address{Name: msg.FromName, Address: msg.FromEmail}).String()
		addr = msg.FromEmail
	case msg.FromEmail != "":
		header = msg.FromEmail
		addr = msg.FromEmail
	default:
		header = s.cfg.From
		addr = s.cfg.From
	}
	if parsed, parseErr := mail.ParseAddress(addr); parseErr == nil {
		addr = parsed.Address
	} else if strings.TrimSpace(addr) == "" {
		return "", "", comms.Permanent("no from address available (set SMTP_FROM)")
	}
	return header, addr, nil
}

func buildMIMEMessage(from, to, subject, html string) []byte {
	var b strings.Builder
	b.WriteString("From: " + from + "\r\n")
	b.WriteString("To: " + to + "\r\n")
	b.WriteString("Subject: " + mime.QEncoding.Encode("utf-8", subject) + "\r\n")
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: text/html; charset=UTF-8\r\n")
	b.WriteString("Content-Transfer-Encoding: base64\r\n")
	b.WriteString("\r\n")
	encoded := base64.StdEncoding.EncodeToString([]byte(html))
	for len(encoded) > 76 {
		b.WriteString(encoded[:76] + "\r\n")
		encoded = encoded[76:]
	}
	b.WriteString(encoded + "\r\n")
	return []byte(b.String())
}

// sendDeadline returns the absolute deadline for one whole SMTP session: the
// context deadline when it is sooner, otherwise now+defaultSendTimeout.
func sendDeadline(ctx context.Context, now time.Time) time.Time {
	deadline := now.Add(defaultSendTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	return deadline
}

// deliver opens a fresh SMTP session (lazy, per send) and submits the message.
func (s *Sender) deliver(ctx context.Context, fromAddr, to string, payload []byte) error {
	addr := fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.Port)
	dialer := &net.Dialer{Timeout: s.cfg.DialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	// Overall session deadline on the raw conn (tls.Client inherits it): a
	// stalled server can never wedge the consumer goroutine.
	if err := conn.SetDeadline(sendDeadline(ctx, time.Now())); err != nil {
		conn.Close()
		return fmt.Errorf("set smtp deadline: %w", err)
	}
	tlsConfig := &tls.Config{
		ServerName:         s.cfg.Host,
		InsecureSkipVerify: s.cfg.InsecureSkipVerify, //nolint:gosec // opt-in via SMTP_TLS_INSECURE_SKIP_VERIFY
	}
	if s.cfg.Secure {
		conn = tls.Client(conn, tlsConfig)
	}
	client, err := smtp.NewClient(conn, s.cfg.Host)
	if err != nil {
		conn.Close()
		return fmt.Errorf("smtp handshake: %w", err)
	}
	defer client.Close()

	if !s.cfg.Secure {
		// TLS is required before AUTH (and before any mail submission): if
		// the server does not offer STARTTLS we refuse to proceed rather
		// than ever talk (or authenticate) in plaintext.
		if ok, _ := client.Extension("STARTTLS"); !ok {
			return fmt.Errorf("smtp server %s does not advertise STARTTLS; refusing to send without TLS (use SMTP_SECURE=true for implicit TLS)", s.cfg.Host)
		}
		if err := client.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("starttls: %w", err)
		}
	}
	if s.cfg.User != "" {
		auth := s.pickAuth(client)
		if auth != nil {
			if err := client.Auth(auth); err != nil {
				return fmt.Errorf("smtp auth: %w", err)
			}
		}
	}
	if err := client.Mail(fromAddr); err != nil {
		return fmt.Errorf("smtp MAIL FROM: %w", err)
	}
	if err := client.Rcpt(to); err != nil {
		return fmt.Errorf("smtp RCPT TO: %w", err)
	}
	writer, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp DATA: %w", err)
	}
	if _, err := writer.Write(payload); err != nil {
		writer.Close()
		return fmt.Errorf("smtp write body: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("smtp close body: %w", err)
	}
	// The server accepted the DATA phase: the message is queued. From here
	// on any QUIT/close error must NOT fail the send — failing would make
	// the consumer DLQ (or resend) a mail that was already delivered.
	if err := client.Quit(); err != nil {
		log.Printf("[email] warning: QUIT after accepted DATA failed (send treated as success): %v", err)
	}
	return nil
}

// pickAuth prefers PLAIN and falls back to LOGIN (some relays only offer LOGIN).
func (s *Sender) pickAuth(client *smtp.Client) smtp.Auth {
	if ok, mechanisms := client.Extension("AUTH"); ok {
		if strings.Contains(mechanisms, "PLAIN") {
			return smtp.PlainAuth("", s.cfg.User, s.cfg.Password, s.cfg.Host)
		}
		if strings.Contains(mechanisms, "LOGIN") {
			return &loginAuth{user: s.cfg.User, password: s.cfg.Password}
		}
		if strings.Contains(mechanisms, "CRAM-MD5") {
			return smtp.CRAMMD5Auth(s.cfg.User, s.cfg.Password)
		}
	}
	return smtp.PlainAuth("", s.cfg.User, s.cfg.Password, s.cfg.Host)
}

// loginAuth implements the (non-standard but common) SMTP LOGIN mechanism.
type loginAuth struct {
	user     string
	password string
}

func (a *loginAuth) Start(server *smtp.ServerInfo) (string, []byte, error) {
	// Mirror net/smtp PlainAuth: never send credentials over an unencrypted
	// connection. deliver() upgrades via STARTTLS (or implicit TLS) before
	// AUTH, so a false here means something went badly wrong — refuse.
	if !server.TLS {
		return "", nil, errors.New("smtp: LOGIN auth refused on unencrypted connection")
	}
	return "LOGIN", nil, nil
}

func (a *loginAuth) Next(fromServer []byte, more bool) ([]byte, error) {
	if !more {
		return nil, nil
	}
	prompt := strings.ToLower(strings.TrimSpace(string(fromServer)))
	switch {
	case strings.HasPrefix(prompt, "username"):
		return []byte(a.user), nil
	case strings.HasPrefix(prompt, "password"):
		return []byte(a.password), nil
	default:
		return nil, fmt.Errorf("unexpected LOGIN prompt: %q", fromServer)
	}
}

func hasValue(v any) bool {
	switch value := v.(type) {
	case nil:
		return false
	case string:
		return strings.TrimSpace(value) != ""
	default:
		return true
	}
}
