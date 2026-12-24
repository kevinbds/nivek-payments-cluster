package natsx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// Permanent marks an error that no retry can fix. The message goes straight
// to the dead letter stream.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Consumer describes a durable, shared consumer. Replicas with the same Name
// split the messages.
type Consumer struct {
	Stream      string
	Name        string
	Subjects    []string
	AckWait     time.Duration // default 10s; a handler gets nine tenths of it
	MaxDeliver  int           // default 20, about two minutes, then the message is dead
	Concurrency int           // messages in progress per pod, default 1
}

// Message is what a handler receives.
type Message struct {
	Subject  string
	ID       string // the same after a replay
	Data     []byte
	Sequence uint64
	Attempt  int
	Time     time.Time
}

// Handler returns nil to ack. Delivery is at least once and a retry changes the
// order: handlers must be idempotent. They must also return when ctx ends,
// because by then the broker is about to give the message to another pod.
type Handler func(ctx context.Context, m Message) error

// After this many deliveries without an answer a message may be what kills the
// pod, so it runs alone and does not take healthy ones with it.
const suspect = 4

// Consume blocks until ctx ends and the messages in progress are done. It
// returns an error when the consumer is gone; a new Connect creates it again.
func (c *Client) Consume(ctx context.Context, spec Consumer, h Handler) error {
	if spec.AckWait == 0 {
		spec.AckWait = 10 * time.Second
	}
	if spec.MaxDeliver == 0 {
		spec.MaxDeliver = 20
	}
	if spec.Concurrency == 0 {
		spec.Concurrency = 1
	}
	var cons jetstream.Consumer
	err := platform.WaitFor(ctx, "consumer "+spec.Name, refused, func() (err error) {
		cons, err = c.attach(ctx, spec)
		return err
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("consumer %s: %w", spec.Name, err)
	}
	w := worker{Client: c, spec: spec, cons: cons, h: h, room: semaphore.NewWeighted(int64(spec.Concurrency))}
	g, ctx := errgroup.WithContext(ctx)
	for range spec.Concurrency {
		g.Go(func() error { return w.run(ctx) })
	}
	return g.Wait()
}

func (c *Client) attach(ctx context.Context, spec Consumer) (jetstream.Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cons, err := c.JS.Consumer(ctx, spec.Stream, spec.Name)
	switch {
	case errors.Is(err, jetstream.ErrConsumerNotFound):
	case err != nil:
		return nil, err
	case newer(cons.CachedInfo().Config.Metadata):
		return cons, nil
	}
	// The broker never gives up by itself (MaxDeliver -1). The consumer writes
	// the dead letter first, and a pod can die right before that.
	return c.JS.CreateOrUpdateConsumer(ctx, spec.Stream, jetstream.ConsumerConfig{
		Durable: spec.Name, FilterSubjects: spec.Subjects, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: spec.AckWait, MaxDeliver: -1, MaxAckPending: 1024, Metadata: version()})
}

type worker struct {
	*Client
	spec Consumer
	cons jetstream.Consumer
	h    Handler
	room *semaphore.Weighted
}

// run asks for one message at a time: AckWait runs from the moment the broker
// sends a message, so none may wait in a local buffer.
func (w worker) run(ctx context.Context) error {
	failures, silent := 0, 0
	for ctx.Err() == nil {
		// When everything fails, a dependency is down. Slowing down keeps the
		// backlog in the stream instead of spending its attempts.
		if failures >= 3 && !sleep(ctx, backoff(failures)) {
			break
		}
		pull, cancel := context.WithTimeout(ctx, 5*time.Second)
		m, err := w.cons.Next(jetstream.FetchContext(pull))
		cancel()
		switch {
		case err == nil:
			silent = 0
			if w.handle(ctx, m) {
				failures = 0
			} else {
				failures++
			}
		case ctx.Err() != nil, errors.Is(err, nats.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		case errors.Is(err, jetstream.ErrConsumerDeleted):
			return fmt.Errorf("consumer %s: %w", w.spec.Name, err)
		default:
			slog.WarnContext(ctx, "cannot read the queue", "consumer", w.spec.Name, "err", err)
			if errors.Is(err, nats.ErrNoResponders) {
				if silent++; silent == 5 {
					return fmt.Errorf("consumer %s is gone: %w", w.spec.Name, err)
				}
			}
			sleep(ctx, time.Second)
		}
	}
	return nil
}

// handle reports false when the message has to come back.
func (w worker) handle(ctx context.Context, m jetstream.Msg) bool {
	meta, err := m.Metadata()
	if err != nil {
		slog.ErrorContext(ctx, "message without metadata", "err", err)
		return false
	}
	// A pod that is stopping finishes what it started.
	ctx = context.WithoutCancel(ctx)
	limited, cancel := context.WithTimeout(ctx, w.spec.AckWait*9/10)
	defer cancel()

	attempt := int(meta.NumDelivered)
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier(m.Headers()))
	ctx, span := w.tracer.Start(ctx, "process "+m.Subject(), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", m.Subject()),
		attribute.String("messaging.consumer.group.name", w.spec.Name), attribute.Int("messaging.nats.attempt", attempt),
		attribute.Int64("messaging.nats.sequence", int64(meta.Sequence.Stream))))
	defer span.End()
	limited = trace.ContextWithSpan(limited, span)

	start, outcome := time.Now(), "ack"
	defer func() {
		attrs := metric.WithAttributes(attribute.String("messaging.consumer.group.name", w.spec.Name), attribute.String("messaging.destination.name", m.Subject()), attribute.String("outcome", outcome))
		w.handled.Add(ctx, 1, attrs)
		w.duration.Record(ctx, time.Since(start).Seconds(), attrs)
	}()

	if attempt > w.spec.MaxDeliver {
		// Every delivery ended without an answer: the pod died each time.
		err = Permanent(fmt.Errorf("delivered %d times without an answer", attempt-1))
	} else {
		err = w.call(limited, Message{Subject: m.Subject(), ID: messageID(m.Headers()), Data: m.Data(),
			Sequence: meta.Sequence.Stream, Attempt: attempt, Time: meta.Timestamp})
	}
	if err == nil {
		if err := m.Ack(); err != nil {
			slog.WarnContext(ctx, "ack failed, the message will come back", "err", err)
		}
		return true
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())

	var fatal permanent
	if errors.As(err, &fatal) || attempt >= w.spec.MaxDeliver {
		if dlq := w.bury(ctx, w.spec, m, meta, err); dlq != nil {
			slog.ErrorContext(ctx, "dead letter not written, retrying the message", "err", dlq)
			outcome = "retry"
			_ = m.NakWithDelay(30 * time.Second)
			return false
		}
		outcome = "dead"
		slog.ErrorContext(ctx, "message is dead", "subject", m.Subject(), "consumer", w.spec.Name, "attempts", attempt, "err", err)
		_ = m.TermWithReason(short(err.Error()))
		return true
	}
	outcome = "retry"
	wait := backoff(attempt)
	slog.WarnContext(ctx, "message failed, will retry", "subject", m.Subject(), "consumer", w.spec.Name, "attempt", attempt, "wait", wait.String(), "err", err)
	_ = m.NakWithDelay(wait)
	return false
}

func (w worker) call(ctx context.Context, m Message) (err error) {
	room := int64(1)
	if m.Attempt >= suspect {
		room = int64(w.spec.Concurrency)
	}
	if err := w.room.Acquire(ctx, room); err != nil {
		return fmt.Errorf("no room to run: %w", err)
	}
	defer w.room.Release(room)
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			slog.ErrorContext(ctx, "handler panic", "err", err, "stack", string(debug.Stack()))
		}
	}()
	return w.h(ctx, m)
}

// backoff is 100 ms, 200 ms, 400 ms and so on, up to 10 s.
func backoff(n int) time.Duration {
	return min(100*time.Millisecond<<min(n-1, 7), 10*time.Second)
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
