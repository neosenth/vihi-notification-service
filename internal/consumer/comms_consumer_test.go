package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/email"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/sms"
	"github.com/nats-io/nats.go"
)

func TestDecodeEmailCommand(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr string
		check   func(t *testing.T, cmd *emailCommandData)
	}{
		{
			name: "valid full command",
			payload: `{
				"specversion": "1.0",
				"type": "notification.email.command",
				"source": "vihi-user-service",
				"id": "evt-1",
				"time": "2026-07-05T10:00:00.000Z",
				"data": {
					"messageId": "m-1",
					"timestamp": "2026-07-05T10:00:00.000Z",
					"recipient": "user@example.com",
					"subject": "Your OTP",
					"fromName": "Neosenth",
					"fromEmail": "no-reply@neosenth.com",
					"templateName": "NEOSENTH_OTP",
					"data": {"otp": "123456", "userName": "Asha", "expiryMinutes": 10}
				}
			}`,
			check: func(t *testing.T, cmd *emailCommandData) {
				if cmd.Recipient != "user@example.com" {
					t.Errorf("recipient = %q", cmd.Recipient)
				}
				if cmd.Subject != "Your OTP" {
					t.Errorf("subject = %q", cmd.Subject)
				}
				if cmd.FromName != "Neosenth" || cmd.FromEmail != "no-reply@neosenth.com" {
					t.Errorf("from = %q <%q>", cmd.FromName, cmd.FromEmail)
				}
				if cmd.TemplateName != "NEOSENTH_OTP" {
					t.Errorf("templateName = %q", cmd.TemplateName)
				}
				if cmd.Data["otp"] != "123456" {
					t.Errorf("data.otp = %v", cmd.Data["otp"])
				}
				if cmd.Data["expiryMinutes"] != float64(10) {
					t.Errorf("data.expiryMinutes = %v", cmd.Data["expiryMinutes"])
				}
			},
		},
		{
			name:    "malformed JSON",
			payload: `{not json`,
			wantErr: "failed to parse",
		},
		{
			name:    "wrong specversion",
			payload: `{"specversion":"0.3","data":{"recipient":"a@b.com"}}`,
			wantErr: "invalid CloudEvent",
		},
		{
			name:    "missing data",
			payload: `{"specversion":"1.0","type":"x","id":"1"}`,
			wantErr: "invalid CloudEvent",
		},
		{
			name:    "null data",
			payload: `{"specversion":"1.0","data":null}`,
			wantErr: "invalid CloudEvent",
		},
		{
			name:    "data wrong shape",
			payload: `{"specversion":"1.0","data":{"recipient":123}}`,
			wantErr: "failed to parse email",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd, err := decodeEmailCommand([]byte(tt.payload))
			if tt.wantErr != "" {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if !comms.IsPermanent(err) {
					t.Errorf("decode errors must be permanent (DLQ, no retry), got %v", err)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("decodeEmailCommand: %v", err)
			}
			tt.check(t, cmd)
		})
	}
}

func TestDecodeSMSCommand(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr string
		check   func(t *testing.T, cmd *smsCommandData)
	}{
		{
			name: "valid command",
			payload: `{
				"specversion": "1.0",
				"type": "notification.sms.command",
				"source": "vihi-user-service",
				"id": "evt-2",
				"time": "2026-07-05T10:00:00.000Z",
				"data": {
					"messageId": "m-2",
					"recipient": "+916302982475",
					"templateName": "NEOSENTH_OTP",
					"data": {"otp": "482913", "androidSmsRetrieverAppHash": "AbCdEfGhIjK"}
				}
			}`,
			check: func(t *testing.T, cmd *smsCommandData) {
				if cmd.Recipient != "+916302982475" {
					t.Errorf("recipient = %q", cmd.Recipient)
				}
				if cmd.TemplateName != "NEOSENTH_OTP" {
					t.Errorf("templateName = %q", cmd.TemplateName)
				}
				if cmd.Data["otp"] != "482913" {
					t.Errorf("data.otp = %v", cmd.Data["otp"])
				}
				if cmd.Data["androidSmsRetrieverAppHash"] != "AbCdEfGhIjK" {
					t.Errorf("data.androidSmsRetrieverAppHash = %v", cmd.Data["androidSmsRetrieverAppHash"])
				}
			},
		},
		{
			name:    "malformed JSON",
			payload: `not json at all`,
			wantErr: "failed to parse",
		},
		{
			name:    "missing data",
			payload: `{"specversion":"1.0"}`,
			wantErr: "invalid CloudEvent",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd, err := decodeSMSCommand([]byte(tt.payload))
			if tt.wantErr != "" {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if !comms.IsPermanent(err) {
					t.Errorf("decode errors must be permanent (DLQ, no retry), got %v", err)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("decodeSMSCommand: %v", err)
			}
			tt.check(t, cmd)
		})
	}
}

// TestDLQEnvelopeShape pins the DLQ JSON byte-for-byte to the Node DlqEnvelope
// (same keys, same order, details omitted when unset).
func TestDLQEnvelopeShape(t *testing.T) {
	at := time.Date(2026, 7, 5, 10, 30, 0, 123000000, time.UTC)
	envelope := buildDLQEnvelope(
		"email",
		"vihi.notification.email.commands.v1",
		"vihi.notification.email.commands.dlq.v1",
		`{"specversion":"1.0"}`,
		"boom",
		false,
		"handler_failure",
		5,
		nil,
		"vihi-notification-service",
		"11111111-2222-3333-4444-555555555555",
		at,
	)
	got, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"specversion":"1.0",` +
		`"type":"notification.email.command.failed",` +
		`"source":"vihi-notification-service",` +
		`"id":"11111111-2222-3333-4444-555555555555",` +
		`"time":"2026-07-05T10:30:00.123Z",` +
		`"data":{` +
		`"kind":"email",` +
		`"originalSubject":"vihi.notification.email.commands.v1",` +
		`"dlqSubject":"vihi.notification.email.commands.dlq.v1",` +
		`"originalPayload":"{\"specversion\":\"1.0\"}",` +
		`"error":"boom",` +
		`"retryable":false,` +
		`"failureType":"handler_failure",` +
		`"deliveryAttempts":5}}`
	if string(got) != want {
		t.Errorf("DLQ envelope mismatch:\n got: %s\nwant: %s", got, want)
	}
}

func TestDLQEnvelopeSMSType(t *testing.T) {
	envelope := buildDLQEnvelope(
		"sms",
		"vihi.notification.sms.commands.v1",
		"vihi.notification.sms.commands.dlq.v1",
		"payload",
		"send failed",
		false,
		"runtime_failure",
		5,
		map[string]any{"errorType": "runtime_error"},
		"custom-client-name",
		"id-1",
		time.Unix(0, 0).UTC(),
	)
	if envelope.Type != "notification.sms.command.failed" {
		t.Errorf("type = %q", envelope.Type)
	}
	if envelope.Source != "custom-client-name" {
		t.Errorf("source = %q, want configured NATS client name", envelope.Source)
	}
	if envelope.Data.FailureType != "runtime_failure" {
		t.Errorf("failureType = %q", envelope.Data.FailureType)
	}
	if envelope.Data.DLQSubject != "vihi.notification.sms.commands.dlq.v1" {
		t.Errorf("dlqSubject = %q", envelope.Data.DLQSubject)
	}
	details, ok := envelope.Data.Details.(map[string]any)
	if !ok || details["errorType"] != "runtime_error" {
		t.Errorf("details = %v, want errorType runtime_error", envelope.Data.Details)
	}
}

// --- processMessage semantics (Node parity) ---

type fakeEmailSender struct {
	err   error
	panic bool
	calls int
}

func (f *fakeEmailSender) Send(_ context.Context, _ email.Message) error {
	f.calls++
	if f.panic {
		panic("email handler exploded")
	}
	return f.err
}

type fakeSMSSender struct {
	err   error
	calls int
}

func (f *fakeSMSSender) Send(_ context.Context, _ sms.Message) error {
	f.calls++
	return f.err
}

type fakePublisher struct {
	err      error
	subjects []string
	payloads [][]byte
}

func (f *fakePublisher) Publish(subj string, data []byte, _ ...nats.PubOpt) (*nats.PubAck, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.subjects = append(f.subjects, subj)
	f.payloads = append(f.payloads, data)
	return &nats.PubAck{Stream: commsStreamName}, nil
}

type fakeMsg struct {
	payload   []byte
	attempts  int
	acked     bool
	naked     bool
	nakDelay  time.Duration
	ackFailed error
}

func (f *fakeMsg) Payload() []byte { return f.payload }

func (f *fakeMsg) AckMsg() error {
	f.acked = true
	return f.ackFailed
}

func (f *fakeMsg) NakMsg(delay time.Duration) error {
	f.naked = true
	f.nakDelay = delay
	return nil
}

func (f *fakeMsg) Attempts() int {
	if f.attempts > 0 {
		return f.attempts
	}
	return 1
}

func newTestCommsConsumer(emailS *fakeEmailSender, smsS *fakeSMSSender, pub *fakePublisher) *CommsConsumer {
	return &CommsConsumer{
		nats: &config.NATSConfig{ClientName: "test-client"},
		cfg: &config.CommsConfig{
			Subjects: config.CommsSubjects{
				Email:    "vihi.notification.email.commands.v1",
				SMS:      "vihi.notification.sms.commands.v1",
				EmailDLQ: "vihi.notification.email.commands.dlq.v1",
				SMSDLQ:   "vihi.notification.sms.commands.dlq.v1",
			},
		},
		email: emailS,
		sms:   smsS,
		pub:   pub,
		now:   func() time.Time { return time.Date(2026, 7, 5, 10, 0, 0, 0, time.UTC) },
		newID: func() string { return "test-id" },
	}
}

const validEmailPayload = `{"specversion":"1.0","type":"notification.email.command","source":"t","id":"1","data":{"messageId":"m-1","recipient":"a@b.com","subject":"S","templateName":"NEOSENTH_OTP","data":{"otp":"123456"}}}`

func TestProcessMessageSuccessAcks(t *testing.T) {
	emailS := &fakeEmailSender{}
	pub := &fakePublisher{}
	c := newTestCommsConsumer(emailS, &fakeSMSSender{}, pub)
	msg := &fakeMsg{payload: []byte(validEmailPayload)}

	c.processMessage(context.Background(), "email", c.cfg.Subjects.Email, msg)

	if !msg.acked || msg.naked {
		t.Errorf("acked=%v naked=%v, want ack only", msg.acked, msg.naked)
	}
	if len(pub.subjects) != 0 {
		t.Errorf("no DLQ expected on success, got %v", pub.subjects)
	}
	if emailS.calls != 1 {
		t.Errorf("email handler calls = %d, want 1", emailS.calls)
	}
}

// TestProcessMessageFailureDLQsImmediately: ANY handler failure — even on
// the FIRST delivery attempt — publishes a DLQ envelope and acks. No retry
// lane, matching the Node service.
func TestProcessMessageFailureDLQsImmediately(t *testing.T) {
	emailS := &fakeEmailSender{err: comms.PermanentDetailed(
		map[string]any{"errorType": "validation_error", "validationErrors": []string{"recipient email is required"}},
		"recipient email is required",
	)}
	pub := &fakePublisher{}
	c := newTestCommsConsumer(emailS, &fakeSMSSender{}, pub)
	msg := &fakeMsg{payload: []byte(validEmailPayload), attempts: 1}

	c.processMessage(context.Background(), "email", c.cfg.Subjects.Email, msg)

	if !msg.acked || msg.naked {
		t.Fatalf("acked=%v naked=%v, want DLQ+ack with no nak", msg.acked, msg.naked)
	}
	if len(pub.subjects) != 1 || pub.subjects[0] != c.cfg.Subjects.EmailDLQ {
		t.Fatalf("DLQ subjects = %v, want one publish to email DLQ", pub.subjects)
	}
	var envelope dlqEnvelope
	if err := json.Unmarshal(pub.payloads[0], &envelope); err != nil {
		t.Fatalf("unmarshal DLQ payload: %v", err)
	}
	if envelope.Data.FailureType != "handler_failure" {
		t.Errorf("failureType = %q, want handler_failure", envelope.Data.FailureType)
	}
	if envelope.Source != "test-client" {
		t.Errorf("source = %q, want configured NATS client name", envelope.Source)
	}
	details, ok := envelope.Data.Details.(map[string]any)
	if !ok {
		t.Fatalf("details missing from DLQ envelope: %s", pub.payloads[0])
	}
	if details["errorType"] != "validation_error" {
		t.Errorf("details.errorType = %v", details["errorType"])
	}
	if list, ok := details["validationErrors"].([]any); !ok || len(list) != 1 {
		t.Errorf("details.validationErrors = %v", details["validationErrors"])
	}
}

// TestProcessMessageTransportFailureAlsoDLQs: transport (send) errors are
// handler failures too — straight to the DLQ, no nak.
func TestProcessMessageTransportFailureAlsoDLQs(t *testing.T) {
	smsS := &fakeSMSSender{err: comms.WithDetails(
		errors.New("2factor returned HTTP 500"),
		map[string]any{"errorType": "two_factor_error", "responseBody": "oops"},
	)}
	pub := &fakePublisher{}
	c := newTestCommsConsumer(&fakeEmailSender{}, smsS, pub)
	payload := `{"specversion":"1.0","data":{"messageId":"m","recipient":"+911234567890","templateName":"NEOSENTH_OTP","data":{"otp":"123456"}}}`
	msg := &fakeMsg{payload: []byte(payload)}

	c.processMessage(context.Background(), "sms", c.cfg.Subjects.SMS, msg)

	if !msg.acked || msg.naked {
		t.Fatalf("acked=%v naked=%v, want DLQ+ack", msg.acked, msg.naked)
	}
	if len(pub.subjects) != 1 || pub.subjects[0] != c.cfg.Subjects.SMSDLQ {
		t.Fatalf("DLQ subjects = %v, want one publish to sms DLQ", pub.subjects)
	}
	var envelope dlqEnvelope
	if err := json.Unmarshal(pub.payloads[0], &envelope); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if envelope.Data.FailureType != "handler_failure" {
		t.Errorf("failureType = %q, want handler_failure for send errors", envelope.Data.FailureType)
	}
	details, _ := envelope.Data.Details.(map[string]any)
	if details["responseBody"] != "oops" {
		t.Errorf("details.responseBody = %v, want 2Factor snippet", details["responseBody"])
	}
}

// TestProcessMessageDLQPublishFailureNaks: the ONLY nak path — the DLQ
// publish itself failed, so JetStream must redeliver.
func TestProcessMessageDLQPublishFailureNaks(t *testing.T) {
	emailS := &fakeEmailSender{err: errors.New("smtp down")}
	pub := &fakePublisher{err: errors.New("nats unavailable")}
	c := newTestCommsConsumer(emailS, &fakeSMSSender{}, pub)
	msg := &fakeMsg{payload: []byte(validEmailPayload)}

	c.processMessage(context.Background(), "email", c.cfg.Subjects.Email, msg)

	if msg.acked {
		t.Error("message must NOT be acked when the DLQ publish fails")
	}
	if !msg.naked {
		t.Fatal("message must be naked when the DLQ publish fails")
	}
	if msg.nakDelay != dlqNakDelay {
		t.Errorf("nak delay = %v, want %v", msg.nakDelay, dlqNakDelay)
	}
}

// TestProcessMessageEmptyPayloadAcks: empty/whitespace payload is logged and
// acked with no DLQ and no handler call (Node parity).
func TestProcessMessageEmptyPayloadAcks(t *testing.T) {
	for _, payload := range []string{"", "   ", "\n\t "} {
		emailS := &fakeEmailSender{}
		pub := &fakePublisher{}
		c := newTestCommsConsumer(emailS, &fakeSMSSender{}, pub)
		msg := &fakeMsg{payload: []byte(payload)}

		c.processMessage(context.Background(), "email", c.cfg.Subjects.Email, msg)

		if !msg.acked || msg.naked {
			t.Errorf("payload %q: acked=%v naked=%v, want ack only", payload, msg.acked, msg.naked)
		}
		if len(pub.subjects) != 0 {
			t.Errorf("payload %q: empty payload must not DLQ, got %v", payload, pub.subjects)
		}
		if emailS.calls != 0 {
			t.Errorf("payload %q: handler must not run on empty payload", payload)
		}
	}
}

// TestProcessMessagePanicIsRuntimeFailure: a panicking handler is recovered
// and DLQ'd with failureType runtime_failure.
func TestProcessMessagePanicIsRuntimeFailure(t *testing.T) {
	emailS := &fakeEmailSender{panic: true}
	pub := &fakePublisher{}
	c := newTestCommsConsumer(emailS, &fakeSMSSender{}, pub)
	msg := &fakeMsg{payload: []byte(validEmailPayload)}

	c.processMessage(context.Background(), "email", c.cfg.Subjects.Email, msg)

	if !msg.acked {
		t.Fatal("panicking handler must still ack after DLQ")
	}
	if len(pub.payloads) != 1 {
		t.Fatalf("DLQ publishes = %d, want 1", len(pub.payloads))
	}
	var envelope dlqEnvelope
	if err := json.Unmarshal(pub.payloads[0], &envelope); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if envelope.Data.FailureType != "runtime_failure" {
		t.Errorf("failureType = %q, want runtime_failure for panics", envelope.Data.FailureType)
	}
	if !strings.Contains(envelope.Data.Error, "email handler exploded") {
		t.Errorf("error = %q, want panic value", envelope.Data.Error)
	}
}

// --- push→pull migration planning ---

func TestPlanPullSubscribe(t *testing.T) {
	pushInfo := &nats.ConsumerInfo{
		Config:   nats.ConsumerConfig{DeliverSubject: "_INBOX.legacy.push"},
		AckFloor: nats.SequenceInfo{Stream: 41},
	}
	pullInfo := &nats.ConsumerInfo{Config: nats.ConsumerConfig{}}

	tests := []struct {
		name    string
		info    *nats.ConsumerInfo
		infoErr error
		want    pullPlan
		wantErr bool
	}{
		{
			name: "legacy push consumer is deleted and position preserved",
			info: pushInfo,
			want: pullPlan{deleteLegacyPush: true, startSeq: 42},
		},
		{
			name: "existing pull consumer binds as-is",
			info: pullInfo,
			want: pullPlan{},
		},
		{
			name:    "no prior consumer gets DeliverNew",
			infoErr: nats.ErrConsumerNotFound,
			want:    pullPlan{deliverNew: true},
		},
		{
			name:    "generic lookup error propagates without deleting anything",
			infoErr: errors.New("jetstream unavailable"),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, err := planPullSubscribe(tt.info, tt.infoErr)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if plan.deleteLegacyPush {
					t.Error("generic errors must never delete a consumer")
				}
				return
			}
			if err != nil {
				t.Fatalf("planPullSubscribe: %v", err)
			}
			if plan != tt.want {
				t.Errorf("plan = %+v, want %+v", plan, tt.want)
			}
		})
	}
}
