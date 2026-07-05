package consumer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/comms"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/email"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/sms"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// commsStreamName is the JetStream stream carrying email/SMS commands + DLQs.
const commsStreamName = "NOTIFICATION_COMMANDS"

// commsDurableBase matches the retired Node comms-service NATS_DURABLE value
// (comms-service-group). The Node consumer registered one durable per subject
// by appending "-email"/"-sms" — we mirror those exact names so this service
// resumes the same JetStream consumers.
const commsDurableBase = "comms-service-group"

// dlqNakDelay is the redelivery delay used ONLY when publishing to the DLQ
// itself fails; JetStream then redelivers until the DLQ publish succeeds.
const dlqNakDelay = 5 * time.Second

type emailSender interface {
	Send(ctx context.Context, msg email.Message) error
}

type smsSender interface {
	Send(ctx context.Context, msg sms.Message) error
}

// jsPublisher abstracts JetStream publish so tests can fake the DLQ lane.
// nats.JetStreamContext satisfies it.
type jsPublisher interface {
	Publish(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error)
}

// commsInboundMsg abstracts the ack/nak surface of *nats.Msg for tests.
type commsInboundMsg interface {
	Payload() []byte
	AckMsg() error
	NakMsg(delay time.Duration) error
	Attempts() int
}

// natsInboundMsg adapts *nats.Msg to commsInboundMsg.
type natsInboundMsg struct{ msg *nats.Msg }

func (m natsInboundMsg) Payload() []byte { return m.msg.Data }

func (m natsInboundMsg) AckMsg() error { return m.msg.Ack() }

func (m natsInboundMsg) NakMsg(delay time.Duration) error { return m.msg.NakWithDelay(delay) }

func (m natsInboundMsg) Attempts() int {
	if meta, err := m.msg.Metadata(); err == nil && meta.NumDelivered > 0 {
		return int(meta.NumDelivered)
	}
	return 1
}

// CommsConsumer consumes email/SMS commands from the NOTIFICATION_COMMANDS
// stream and dispatches them to the SMTP/2Factor senders. It is the Go port
// of the Node vihi-comms-service NATS consumer.
//
// Failure semantics mirror the Node service exactly: ANY handler failure
// (parse, validation, template, transport) is published to the DLQ
// immediately and the message is acked. There is no retry lane and no
// server-side MaxDeliver; only a failed DLQ publish naks the message so
// JetStream redelivers until the DLQ publish succeeds.
type CommsConsumer struct {
	// mu guards nc/js/pub/subs/stopped so Stop racing a slow Start is safe.
	mu      sync.Mutex
	nc      *nats.Conn
	js      nats.JetStreamContext
	pub     jsPublisher
	subs    []subjectSubscription
	stopped bool

	nats  *config.NATSConfig
	cfg   *config.CommsConfig
	email emailSender
	sms   smsSender
	now   func() time.Time
	newID func() string
}

// NewCommsConsumer creates the comms consumer.
func NewCommsConsumer(
	natsCfg *config.NATSConfig,
	cfg *config.CommsConfig,
	emailSender emailSender,
	smsSender smsSender,
) *CommsConsumer {
	return &CommsConsumer{
		nats:  natsCfg,
		cfg:   cfg,
		email: emailSender,
		sms:   smsSender,
		now:   time.Now,
		newID: func() string { return uuid.NewString() },
	}
}

// Start connects to NATS and starts pull consumers for the email and SMS
// command subjects. If EITHER subscription fails, Start returns an error
// (the caller fails loudly when the comms lane is enabled).
func (c *CommsConsumer) Start(ctx context.Context) error {
	if len(c.nats.Servers) == 0 || strings.TrimSpace(strings.Join(c.nats.Servers, ",")) == "" {
		return fmt.Errorf("NATS_SERVERS is required")
	}
	if strings.TrimSpace(c.nats.AuthToken) == "" {
		return fmt.Errorf("NATS_AUTH_TOKEN is required")
	}
	nc, err := nats.Connect(strings.Join(c.nats.Servers, ","), nats.Token(c.nats.AuthToken), nats.Name(c.nats.ClientName))
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("create JetStream context: %w", err)
	}

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		nc.Close()
		return fmt.Errorf("comms consumer already stopped")
	}
	c.nc = nc
	c.js = js
	c.pub = js
	c.mu.Unlock()

	entries := []struct {
		kind    string
		subject string
		durable string
	}{
		{kind: "email", subject: c.cfg.Subjects.Email, durable: commsDurableBase + "-email"},
		{kind: "sms", subject: c.cfg.Subjects.SMS, durable: commsDurableBase + "-sms"},
	}

	subs := make([]subjectSubscription, 0, len(entries))
	for _, entry := range entries {
		sub, err := c.pullSubscribe(js, entry.subject, entry.durable)
		if err != nil {
			return fmt.Errorf("subscribe subject=%s durable=%s: %w", entry.subject, entry.durable, err)
		}
		subs = append(subs, subjectSubscription{sub: sub, subject: entry.subject, durable: entry.durable})
		log.Printf("[comms] subscribed subject=%s durable=%s", entry.subject, entry.durable)
	}

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return fmt.Errorf("comms consumer stopped during startup")
	}
	c.subs = subs
	c.mu.Unlock()

	for i, entry := range entries {
		go c.consumeSubject(ctx, entry.kind, subs[i])
	}
	return nil
}

// planPullSubscribe decides how to bind/create the durable pull consumer
// from its current ConsumerInfo. Only the legacy push→pull migration ever
// deletes a consumer; any other lookup error is propagated untouched.
type pullPlan struct {
	// deleteLegacyPush: the durable is a leftover Node push consumer —
	// delete it and recreate as pull, resuming at startSeq.
	deleteLegacyPush bool
	startSeq         uint64
	// deliverNew: no prior consumer exists — fresh durable, new messages
	// only (the Node deliver policy).
	deliverNew bool
}

func planPullSubscribe(info *nats.ConsumerInfo, infoErr error) (pullPlan, error) {
	switch {
	case infoErr == nil && info != nil && info.Config.DeliverSubject != "":
		// Legacy push consumer from the Node comms-service: preserve its
		// position by resuming at ack floor + 1.
		return pullPlan{deleteLegacyPush: true, startSeq: info.AckFloor.Stream + 1}, nil
	case infoErr == nil:
		// Existing pull consumer: bind as-is (no deliver-policy option; it
		// must match whatever the consumer was created with).
		return pullPlan{}, nil
	case errors.Is(infoErr, nats.ErrConsumerNotFound):
		return pullPlan{deliverNew: true}, nil
	default:
		return pullPlan{}, fmt.Errorf("consumer info: %w", infoErr)
	}
}

// pullSubscribe binds a pull consumer to the durable, migrating the retired
// Node service's push consumer (same durable name) when one is found.
//
// NOTE: no server-side MaxDeliver is set — the Node service set none, and
// DLQ-on-first-failure semantics never rely on redelivery caps.
func (c *CommsConsumer) pullSubscribe(js nats.JetStreamContext, subject, durable string) (*nats.Subscription, error) {
	info, infoErr := js.ConsumerInfo(commsStreamName, durable)
	plan, err := planPullSubscribe(info, infoErr)
	if err != nil {
		return nil, err
	}
	opts := []nats.SubOpt{
		nats.BindStream(commsStreamName),
		nats.ManualAck(),
		nats.AckExplicit(),
		nats.AckWait(30 * time.Second),
	}
	switch {
	case plan.deleteLegacyPush:
		if delErr := js.DeleteConsumer(commsStreamName, durable); delErr != nil {
			return nil, fmt.Errorf("delete legacy push consumer %s: %w", durable, delErr)
		}
		log.Printf("[comms] migrated legacy push consumer durable=%s to pull (resuming at stream seq %d)", durable, plan.startSeq)
		opts = append(opts, nats.StartSequence(plan.startSeq))
	case plan.deliverNew:
		opts = append(opts, nats.DeliverNew())
	}
	return js.PullSubscribe(subject, durable, opts...)
}

// Stop drains subscriptions and closes the connection. Safe to call while a
// slow Start is still in flight (Start then aborts).
func (c *CommsConsumer) Stop() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped = true
	for _, sub := range c.subs {
		if sub.sub != nil {
			_ = sub.sub.Drain()
		}
	}
	c.subs = nil
	if c.nc != nil {
		c.nc.Close()
		c.nc = nil
	}
	return nil
}

func (c *CommsConsumer) publisher() jsPublisher {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pub
}

func (c *CommsConsumer) consumeSubject(ctx context.Context, kind string, ss subjectSubscription) {
	log.Printf("[comms] starting %s consumer for subject: %s", kind, ss.subject)
	for {
		select {
		case <-ctx.Done():
			log.Printf("[comms] stopping consumer for subject: %s", ss.subject)
			return
		default:
		}

		msgs, err := ss.sub.Fetch(1, nats.MaxWait(2*time.Second))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if err == nats.ErrTimeout {
				continue
			}
			log.Printf("[comms] error fetching message from %s: %v", ss.subject, err)
			time.Sleep(time.Second)
			continue
		}

		for _, msg := range msgs {
			c.processMessage(ctx, kind, ss.subject, natsInboundMsg{msg: msg})
		}
	}
}

// processMessage handles one command with Node-parity semantics:
//   - empty/whitespace payload: log + ack + skip (no DLQ)
//   - success: ack
//   - ANY handler failure: publish DLQ envelope immediately, then ack
//   - DLQ publish failure (only): nak with delay so JetStream redelivers
//     until the DLQ publish succeeds
func (c *CommsConsumer) processMessage(ctx context.Context, kind, subject string, msg commsInboundMsg) {
	payload := msg.Payload()
	if len(bytes.TrimSpace(payload)) == 0 {
		log.Printf("[comms] empty %s payload on %s — acking and skipping", kind, subject)
		c.ack(msg, subject)
		return
	}

	failureType, err := c.dispatch(ctx, kind, payload)
	if err == nil {
		c.ack(msg, subject)
		return
	}

	attempts := msg.Attempts()
	log.Printf("[comms] %s %s (attempt %d) subject=%s: %v", kind, failureType, attempts, subject, err)
	if dlqErr := c.publishDLQ(kind, subject, string(payload), err, failureType, attempts); dlqErr != nil {
		log.Printf("[comms] failed to publish DLQ message subject=%s: %v", subject, dlqErr)
		if nakErr := msg.NakMsg(dlqNakDelay); nakErr != nil {
			log.Printf("[comms] error naking message from %s: %v", subject, nakErr)
		}
		return
	}
	c.ack(msg, subject)
}

func (c *CommsConsumer) ack(msg commsInboundMsg, subject string) {
	if err := msg.AckMsg(); err != nil {
		log.Printf("[comms] error acking message from %s: %v", subject, err)
	}
}

// dispatch runs the kind-specific handler. A panic is recovered and reported
// as failureType "runtime_failure"; every other failure is "handler_failure".
func (c *CommsConsumer) dispatch(ctx context.Context, kind string, payload []byte) (failureType string, err error) {
	failureType = "handler_failure"
	defer func() {
		if r := recover(); r != nil {
			failureType = "runtime_failure"
			err = fmt.Errorf("panic in %s handler: %v", kind, r)
		}
	}()
	switch kind {
	case "email":
		err = c.handleEmail(ctx, payload)
	case "sms":
		err = c.handleSMS(ctx, payload)
	default:
		err = fmt.Errorf("unknown comms kind %q", kind)
	}
	return failureType, err
}

// emailCommandData is the CloudEvent data payload for email commands
// (schema from the Node comms-service types).
type emailCommandData struct {
	MessageID    string         `json:"messageId"`
	Timestamp    string         `json:"timestamp"`
	Recipient    string         `json:"recipient"`
	Subject      string         `json:"subject"`
	FromName     string         `json:"fromName"`
	FromEmail    string         `json:"fromEmail"`
	TemplateName string         `json:"templateName"`
	Data         map[string]any `json:"data"`
}

// smsCommandData is the CloudEvent data payload for SMS commands.
type smsCommandData struct {
	MessageID    string         `json:"messageId"`
	Timestamp    string         `json:"timestamp"`
	Recipient    string         `json:"recipient"`
	TemplateName string         `json:"templateName"`
	Data         map[string]any `json:"data"`
}

// decodeCommsEnvelope validates the CloudEvent wrapper (specversion 1.0 +
// non-empty data), mirroring the Node handlers.
func decodeCommsEnvelope(payload []byte) (*cloudEventEnvelope, error) {
	var ce cloudEventEnvelope
	if err := json.Unmarshal(payload, &ce); err != nil {
		return nil, comms.PermanentDetailed(
			map[string]any{"errorType": "parse_error"},
			"failed to parse notification message: %v", err,
		)
	}
	if ce.SpecVersion != "1.0" || len(ce.Data) == 0 || string(ce.Data) == "null" {
		return nil, comms.PermanentDetailed(
			map[string]any{"errorType": "parse_error"},
			"invalid CloudEvent format or missing data",
		)
	}
	return &ce, nil
}

func decodeEmailCommand(payload []byte) (*emailCommandData, error) {
	ce, err := decodeCommsEnvelope(payload)
	if err != nil {
		return nil, err
	}
	var cmd emailCommandData
	if err := json.Unmarshal(ce.Data, &cmd); err != nil {
		return nil, comms.PermanentDetailed(
			map[string]any{"errorType": "parse_error"},
			"failed to parse email notification message: %v", err,
		)
	}
	return &cmd, nil
}

func decodeSMSCommand(payload []byte) (*smsCommandData, error) {
	ce, err := decodeCommsEnvelope(payload)
	if err != nil {
		return nil, err
	}
	var cmd smsCommandData
	if err := json.Unmarshal(ce.Data, &cmd); err != nil {
		return nil, comms.PermanentDetailed(
			map[string]any{"errorType": "parse_error"},
			"failed to parse SMS notification message: %v", err,
		)
	}
	return &cmd, nil
}

func (c *CommsConsumer) handleEmail(ctx context.Context, payload []byte) error {
	cmd, err := decodeEmailCommand(payload)
	if err != nil {
		return err
	}
	return c.email.Send(ctx, email.Message{
		MessageID:    cmd.MessageID,
		Recipient:    cmd.Recipient,
		Subject:      cmd.Subject,
		FromName:     cmd.FromName,
		FromEmail:    cmd.FromEmail,
		TemplateName: cmd.TemplateName,
		Data:         cmd.Data,
	})
}

func (c *CommsConsumer) handleSMS(ctx context.Context, payload []byte) error {
	cmd, err := decodeSMSCommand(payload)
	if err != nil {
		return err
	}
	return c.sms.Send(ctx, sms.Message{
		MessageID:    cmd.MessageID,
		Recipient:    cmd.Recipient,
		TemplateName: cmd.TemplateName,
		Data:         cmd.Data,
	})
}

// dlqEnvelope is byte-compatible (field names and order) with the Node
// DlqEnvelope published to the *.dlq.v1 subjects.
type dlqEnvelope struct {
	SpecVersion string  `json:"specversion"`
	Type        string  `json:"type"`
	Source      string  `json:"source"`
	ID          string  `json:"id"`
	Time        string  `json:"time"`
	Data        dlqData `json:"data"`
}

type dlqData struct {
	Kind             string `json:"kind"`
	OriginalSubject  string `json:"originalSubject"`
	DLQSubject       string `json:"dlqSubject"`
	OriginalPayload  string `json:"originalPayload"`
	Error            string `json:"error"`
	Retryable        bool   `json:"retryable"`
	FailureType      string `json:"failureType"`
	DeliveryAttempts int    `json:"deliveryAttempts"`
	Details          any    `json:"details,omitempty"`
}

func (c *CommsConsumer) publishDLQ(kind, originalSubject, originalPayload string, handlerErr error, failureType string, deliveryAttempts int) error {
	dlqSubject := c.cfg.Subjects.EmailDLQ
	if kind == "sms" {
		dlqSubject = c.cfg.Subjects.SMSDLQ
	}
	envelope := buildDLQEnvelope(
		kind, originalSubject, dlqSubject, originalPayload,
		handlerErr.Error(), false, failureType, deliveryAttempts,
		dlqDetails(handlerErr, failureType),
		c.nats.ClientName, c.newID(), c.now(),
	)
	payload, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("marshal DLQ envelope: %w", err)
	}
	if _, err := c.publisher().Publish(dlqSubject, payload); err != nil {
		return fmt.Errorf("publish DLQ message to %s: %w", dlqSubject, err)
	}
	return nil
}

// dlqDetails extracts the structured details attached to the handler error
// (validation errors, missing template variables, 2Factor response snippet)
// and guarantees an errorType entry.
func dlqDetails(handlerErr error, failureType string) map[string]any {
	details := comms.ErrorDetails(handlerErr)
	if details == nil {
		details = map[string]any{}
	}
	if _, ok := details["errorType"]; !ok {
		switch {
		case failureType == "runtime_failure":
			details["errorType"] = "runtime_error"
		case comms.IsPermanent(handlerErr):
			details["errorType"] = "handler_error"
		default:
			details["errorType"] = "transport_error"
		}
	}
	return details
}

// buildDLQEnvelope is factored out for tests.
func buildDLQEnvelope(
	kind, originalSubject, dlqSubject, originalPayload string,
	errMsg string, retryable bool, failureType string, deliveryAttempts int,
	details map[string]any,
	source, id string, at time.Time,
) dlqEnvelope {
	var detailsField any
	if len(details) > 0 {
		detailsField = details
	}
	return dlqEnvelope{
		SpecVersion: "1.0",
		Type:        fmt.Sprintf("notification.%s.command.failed", kind),
		Source:      source,
		ID:          id,
		Time:        at.UTC().Format("2006-01-02T15:04:05.000Z"),
		Data: dlqData{
			Kind:             kind,
			OriginalSubject:  originalSubject,
			DLQSubject:       dlqSubject,
			OriginalPayload:  originalPayload,
			Error:            errMsg,
			Retryable:        retryable,
			FailureType:      failureType,
			DeliveryAttempts: deliveryAttempts,
			Details:          detailsField,
		},
	}
}
