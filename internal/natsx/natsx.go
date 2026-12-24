// Package natsx is the only door to the queue: streams, publishing with
// deduplication and trace context, and consumers with retries and dead letters.
package natsx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/natsx"

// Headers added to a message that went to the dead letter stream.
const (
	HeaderDeadSubject  = "X-Dead-Subject"
	HeaderDeadConsumer = "X-Dead-Consumer"
	HeaderDeadReason   = "X-Dead-Reason"
	HeaderDeadAttempts = "X-Dead-Attempts"
)

// Streams of the system. docs/contracts.md explains each subject.
var Streams = []jetstream.StreamConfig{
	{Name: "PAYMENTS", Subjects: []string{"payments.>"}, Storage: jetstream.FileStorage, MaxBytes: 64 << 20, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute},
	{Name: "LEDGER", Subjects: []string{"ledger.>"}, Storage: jetstream.FileStorage, MaxBytes: 32 << 20, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute},
	{Name: "CDC", Subjects: []string{"cdc.>"}, Storage: jetstream.FileStorage, MaxBytes: 64 << 20, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute},
	{Name: "DLQ", Subjects: []string{"dlq.>"}, Storage: jetstream.FileStorage, MaxBytes: 16 << 20, Discard: jetstream.DiscardOld},
}

type dialer struct{}

func (dialer) Dial(_, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return platform.DialAddr(ctx, address)
}

// Client is a JetStream connection.
type Client struct {
	NC *nats.Conn
	JS jetstream.JetStream

	tracer   trace.Tracer
	handled  metric.Int64Counter
	duration metric.Float64Histogram
}

// Connect waits for the broker and makes sure every stream exists.
func Connect(ctx context.Context, name string) (*Client, error) {
	nc, err := nats.Connect(platform.Env("NATS_URL", "nats://nats:4222"),
		nats.Name(name+"/"+platform.PodName()), nats.SetCustomDialer(dialer{}), nats.SkipHostLookup(),
		nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(250*time.Millisecond),
		nats.PingInterval(10*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { slog.Warn("queue disconnected", "err", err) }),
		nats.ReconnectHandler(func(*nats.Conn) { slog.Info("queue reconnected") }))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	m := otel.Meter(scope)
	c := &Client{NC: nc, JS: js, tracer: otel.Tracer(scope)}
	c.handled, _ = m.Int64Counter("messaging.client.consumed.messages", metric.WithDescription("Messages handled, by outcome"))
	c.duration, _ = m.Float64Histogram("messaging.process.duration", metric.WithUnit("s"))
	for _, cfg := range Streams {
		if err := retry(ctx, func() error { _, err := js.CreateOrUpdateStream(ctx, cfg); return err }); err != nil {
			nc.Close()
			return nil, fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return c, nil
}

func retry(ctx context.Context, f func() error) error {
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		err := f()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

// Close drains subscriptions and the connection.
func (c *Client) Close() { _ = c.NC.Drain() }

// Publish stores an event and returns only after the broker confirmed it.
// Publishing the same id again inside the dedup window has no effect.
func (c *Client) Publish(ctx context.Context, subject, id string, data []byte) error {
	ctx, span := c.tracer.Start(ctx, "publish "+subject, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
		attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", subject), attribute.String("messaging.message.id", id)))
	defer span.End()
	msg := &nats.Msg{Subject: subject, Data: data, Header: nats.Header{}}
	msg.Header.Set(jetstream.MsgIDHeader, id)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(msg.Header))
	ack, err := c.JS.PublishMsg(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}
	span.SetAttributes(attribute.Int64("messaging.nats.sequence", int64(ack.Sequence)), attribute.Bool("messaging.nats.duplicate", ack.Duplicate))
	return nil
}

// PublishJSON is Publish for a value.
func (c *Client) PublishJSON(ctx context.Context, subject, id string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.Publish(ctx, subject, id, b)
}

// Permanent marks an error that no retry can fix. The message goes straight
// to the dead letter stream.
func Permanent(err error) error { return permanent{err} }

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Consumer describes a durable, shared consumer. Replicas with the same Name
// split the messages.
type Consumer struct {
	Stream      string
	Name        string
	Subjects    []string
	AckWait     time.Duration // default 10s
	MaxDeliver  int           // default 5, then the message is dead
	Concurrency int           // messages in progress per pod, default 1
}

// Message is what a handler receives.
type Message struct {
	Subject  string
	ID       string
	Data     []byte
	Sequence uint64
	Attempt  int
	Time     time.Time
}

// Handler returns nil to ack. Delivery is at least once: handlers must be
// idempotent.
type Handler func(ctx context.Context, m Message) error

// Consume blocks until ctx ends.
func (c *Client) Consume(ctx context.Context, spec Consumer, h Handler) error {
	if spec.AckWait == 0 {
		spec.AckWait = 10 * time.Second
	}
	if spec.MaxDeliver == 0 {
		spec.MaxDeliver = 5
	}
	if spec.Concurrency == 0 {
		spec.Concurrency = 1
	}
	var cons jetstream.Consumer
	err := retry(ctx, func() (err error) {
		// The broker never gives up by itself (MaxDeliver -1). The consumer
		// writes the dead letter first, and a pod can die right before that.
		cons, err = c.JS.CreateOrUpdateConsumer(ctx, spec.Stream, jetstream.ConsumerConfig{
			Durable: spec.Name, FilterSubjects: spec.Subjects, AckPolicy: jetstream.AckExplicitPolicy,
			AckWait: spec.AckWait, MaxDeliver: -1, MaxAckPending: 1024})
		return err
	})
	if err != nil {
		return err
	}
	slots := make(chan struct{}, spec.Concurrency)
	var wg sync.WaitGroup
	cc, err := cons.Consume(func(m jetstream.Msg) {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-slots; wg.Done() }()
			c.handle(ctx, spec, m, h)
		}()
	}, jetstream.PullMaxMessages(max(2, spec.Concurrency*2)), jetstream.PullExpiry(5*time.Second))
	if err != nil {
		return err
	}
	<-ctx.Done()
	cc.Stop()
	wg.Wait()
	return nil
}

func (c *Client) handle(ctx context.Context, spec Consumer, m jetstream.Msg, h Handler) {
	meta, err := m.Metadata()
	if err != nil {
		slog.Error("message without metadata", "err", err)
		return
	}
	attempt := int(meta.NumDelivered)
	ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(m.Headers()))
	ctx, span := c.tracer.Start(ctx, "process "+m.Subject(), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", m.Subject()),
		attribute.String("messaging.consumer.group.name", spec.Name), attribute.Int("messaging.nats.attempt", attempt),
		attribute.Int64("messaging.nats.sequence", int64(meta.Sequence.Stream))))
	defer span.End()

	start, outcome := time.Now(), "ack"
	defer func() {
		attrs := metric.WithAttributes(attribute.String("messaging.consumer.group.name", spec.Name), attribute.String("messaging.destination.name", m.Subject()), attribute.String("outcome", outcome))
		c.handled.Add(ctx, 1, attrs)
		c.duration.Record(ctx, time.Since(start).Seconds(), attrs)
	}()

	err = h(ctx, Message{Subject: m.Subject(), ID: m.Headers().Get(jetstream.MsgIDHeader), Data: m.Data(),
		Sequence: meta.Sequence.Stream, Attempt: attempt, Time: meta.Timestamp})
	if err == nil {
		if err := m.Ack(); err != nil {
			slog.WarnContext(ctx, "ack failed, the message will come back", "err", err)
		}
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())

	var fatal permanent
	if errors.As(err, &fatal) || attempt >= spec.MaxDeliver {
		if dlq := c.bury(ctx, spec, m, attempt, err); dlq != nil {
			slog.ErrorContext(ctx, "dead letter not written, retrying the message", "err", dlq)
			_ = m.NakWithDelay(time.Second)
			outcome = "retry"
			return
		}
		outcome = "dead"
		slog.ErrorContext(ctx, "message is dead", "subject", m.Subject(), "consumer", spec.Name, "attempts", attempt, "err", err)
		_ = m.TermWithReason(err.Error())
		return
	}
	outcome = "retry"
	wait := min(100*time.Millisecond<<(attempt-1), 5*time.Second)
	slog.WarnContext(ctx, "message failed, will retry", "subject", m.Subject(), "consumer", spec.Name, "attempt", attempt, "wait", wait.String(), "err", err)
	_ = m.NakWithDelay(wait)
}

// bury copies a message to dlq.<consumer>.<subject>, with the reason.
func (c *Client) bury(ctx context.Context, spec Consumer, m jetstream.Msg, attempt int, cause error) error {
	msg := &nats.Msg{Subject: "dlq." + spec.Name + "." + m.Subject(), Data: m.Data(), Header: nats.Header{}}
	for k, v := range m.Headers() {
		msg.Header[k] = v
	}
	msg.Header.Set(jetstream.MsgIDHeader, spec.Name+":"+m.Headers().Get(jetstream.MsgIDHeader))
	msg.Header.Set(HeaderDeadSubject, m.Subject())
	msg.Header.Set(HeaderDeadConsumer, spec.Name)
	msg.Header.Set(HeaderDeadReason, cause.Error())
	msg.Header.Set(HeaderDeadAttempts, strconv.Itoa(attempt))
	_, err := c.JS.PublishMsg(ctx, msg)
	return err
}
