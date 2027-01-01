// Package natsx is the only door to the queue: streams, publishing with
// deduplication and trace context, consumers with retries, and dead letters.
package natsx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/natsx"

// configVersion goes up when a stream or a consumer changes. A pod never
// replaces the configuration of a newer one, which would undo a rollout.
const (
	configVersion = 1
	versionKey    = "payments-cluster.version"
)

// Streams of the system. docs/contracts.md explains each subject.
//
// Work queues delete a message when its consumer acks it, so a full stream
// means a real backlog. They accept one consumer per subject. Scores are apart
// from requests because antifraud reads one and writes the other: in the same
// full stream it could not publish the answer that frees the space.
var Streams = []jetstream.StreamConfig{
	workQueue("PAYMENTS", 64<<20, "payments.requested", "payments.approved"),
	workQueue("SCORES", 32<<20, "payments.scored"),
	workQueue("LEDGER", 32<<20, "ledger.>"),
	// Nobody has to handle these. The oldest leave when the space ends.
	{Name: "OUTCOMES", Subjects: []string{"payments.declined", "payments.settled", "payments.failed"}, Storage: jetstream.FileStorage,
		MaxBytes: 8 << 20, Discard: jetstream.DiscardOld, Duplicates: 2 * time.Minute},
	// Read in order, without acks. Only the lake writer purges it, and it keeps
	// the last message it committed.
	{Name: "CDC", Subjects: []string{"cdc.>"}, Storage: jetstream.FileStorage, MaxBytes: 64 << 20, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute},
	// A dead letter is the only copy of its message, so a full stream refuses
	// new ones and they stay where they were.
	{Name: "DLQ", Subjects: []string{"dlq.>"}, Storage: jetstream.FileStorage, MaxBytes: 16 << 20, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute},
}

func workQueue(name string, size int64, subjects ...string) jetstream.StreamConfig {
	return jetstream.StreamConfig{Name: name, Subjects: subjects, Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxBytes: size, Discard: jetstream.DiscardNew, Duplicates: 2 * time.Minute}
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

// Connect waits for the broker and makes sure every stream exists. After that
// the client connects again for as long as it takes, also to a broker that
// refuses the login for a while.
func Connect(ctx context.Context, name string) (*Client, error) {
	nc, err := nats.Connect(platform.Env("NATS_URL", "nats://nats:4222"),
		nats.Name(name+"/"+platform.PodName()), nats.SetCustomDialer(dialer{}), nats.SkipHostLookup(),
		nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(250*time.Millisecond),
		nats.IgnoreAuthErrorAbort(), nats.PingInterval(10*time.Second), nats.FlusherTimeout(10*time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { slog.Warn("queue disconnected", "err", err) }),
		nats.ReconnectHandler(func(*nats.Conn) { slog.Info("queue reconnected") }))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	c := New(nc, js)
	for _, cfg := range Streams {
		if err := platform.WaitFor(ctx, "stream "+cfg.Name, refused, func() error { return c.declare(ctx, cfg) }); err != nil {
			nc.Close()
			return nil, fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return c, nil
}

// New returns a client over connections that somebody else made, to a broker
// that has the streams.
func New(nc *nats.Conn, js jetstream.JetStream) *Client {
	m := otel.Meter(scope)
	c := &Client{NC: nc, JS: js, tracer: otel.Tracer(scope)}
	c.handled, _ = m.Int64Counter("messaging.client.consumed.messages", metric.WithDescription("Messages handled, by outcome"))
	c.duration, _ = m.Float64Histogram("messaging.process.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))
	return c
}

func (c *Client) declare(ctx context.Context, cfg jetstream.StreamConfig) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	s, err := c.JS.Stream(ctx, cfg.Name)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
	case err != nil:
		// While the connection is down this says more than a timeout.
		return errors.Join(err, c.NC.LastError())
	case newer(s.CachedInfo().Config.Metadata):
		return nil
	}
	cfg.Metadata = version()
	_, err = c.JS.CreateOrUpdateStream(ctx, cfg)
	return err
}

// labels of messaging.client.consumed.messages, which the alert rules read.
func labels(consumer, subject, outcome string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("messaging.consumer.group.name", consumer),
		attribute.String("messaging.destination.name", subject), attribute.String("outcome", outcome))
}

func version() map[string]string { return map[string]string{versionKey: strconv.Itoa(configVersion)} }

func newer(metadata map[string]string) bool {
	v, _ := strconv.Atoi(metadata[versionKey])
	return v > configVersion
}

// refused tells an answer that will not change from a broker that is starting.
// The lack of space may be momentary: while several pods create the same
// stream, the broker reserves its space once for each.
func refused(err error) bool {
	var api *jetstream.APIError
	return errors.Is(err, nats.ErrConnectionClosed) || errors.As(err, &api) && api.Code != 503 && api.ErrorCode != 10047
}

// Close sends what is still in the buffer, acks included, and disconnects.
// Call it after every Consume and every publisher returned.
func (c *Client) Close() {
	_ = c.NC.FlushTimeout(2 * time.Second)
	c.NC.Close()
}

// headroom is what a dead letter adds to a message: reason, subject, ids.
const headroom = 8 << 10

// Fits tells if the broker takes the message, and later its dead letter.
func (c *Client) Fits(msg *nats.Msg) bool {
	limit := c.NC.MaxPayload()
	return limit <= 0 || int64(msg.Size()) <= limit-headroom
}

// Publish stores an event and returns only after the broker confirmed it.
// Publishing the same id again within two minutes has no effect, but a work
// queue forgets the ids when the broker restarts: consumers are idempotent.
// Without a connection it fails at once.
func (c *Client) Publish(ctx context.Context, subject, id string, data []byte) error {
	_, err := c.publish(ctx, &nats.Msg{Subject: subject, Data: data, Header: nats.Header{jetstream.MsgIDHeader: {id}}})
	return err
}

func (c *Client) publish(ctx context.Context, msg *nats.Msg) (ack *jetstream.PubAck, err error) {
	// The client would keep the message and send it when the connection is
	// back: after the deadline of ctx, and maybe behind newer events of the same
	// payment.
	if !c.NC.IsConnected() && !c.NC.IsClosed() {
		return nil, nats.ErrDisconnected
	}
	ctx, span := c.tracer.Start(ctx, "publish "+msg.Subject, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
		attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", msg.Subject),
		attribute.String("messaging.message.id", msg.Header.Get(jetstream.MsgIDHeader))))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	if !c.Fits(msg) {
		return nil, fmt.Errorf("%w: %d bytes", nats.ErrMaxPayload, msg.Size())
	}
	otel.GetTextMapPropagator().Inject(ctx, carrier(msg.Header))
	ack, err = c.JS.PublishMsg(ctx, msg)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(attribute.Int64("messaging.nats.sequence", int64(ack.Sequence)), attribute.Bool("messaging.nats.duplicate", ack.Duplicate))
	return ack, nil
}

// PublishJSON is Publish for a value.
func (c *Client) PublishJSON(ctx context.Context, subject, id string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.Publish(ctx, subject, id, b)
}

// Extract returns ctx with the trace that a message carries.
func Extract(ctx context.Context, h nats.Header) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, carrier(h))
}

// carrier keeps names as they are. NATS headers are case-sensitive, and the
// carrier for HTTP would write Traceparent, which other languages do not read.
type carrier nats.Header

func (c carrier) Get(k string) string { return nats.Header(c).Get(k) }
func (c carrier) Set(k, v string)     { nats.Header(c).Set(k, v) }
func (c carrier) Keys() []string      { return slices.Collect(maps.Keys(c)) }
