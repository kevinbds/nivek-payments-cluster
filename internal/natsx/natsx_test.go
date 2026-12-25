//go:build !js

package natsx_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

func connect(t *testing.T) (context.Context, *natsx.Client) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	c, err := natsx.Connect(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.NC.Close)
	return ctx, c
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

func TestPublishTwiceDeliversOnce(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	for range 2 {
		if err := c.Publish(ctx, "payments.requested", "same-id", []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	info, err := c.JS.Stream(ctx, "PAYMENTS")
	if err != nil {
		t.Fatal(err)
	}
	if n := info.CachedInfo().State.Msgs; n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
}

func TestRetryThenDeadLetter(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	var flaky, poison, broken atomic.Int32
	go func() {
		_ = c.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "t", Subjects: []string{"payments.requested"}, MaxDeliver: 3}, func(_ context.Context, m natsx.Message) error {
			switch string(m.Data) {
			case "flaky":
				if flaky.Add(1) < 2 {
					return errors.New("try again")
				}
			case "poison":
				poison.Add(1)
				return errors.New("always fails")
			case "broken":
				broken.Add(1)
				return natsx.Permanent(errors.New("bad payload"))
			}
			return nil
		})
	}()
	for _, id := range []string{"flaky", "poison", "broken"} {
		if err := c.Publish(ctx, "payments.requested", id, []byte(id)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	dead := map[string]int{}
	go func() {
		_ = c.Consume(ctx, natsx.Consumer{Stream: "DLQ", Name: "morgue", Subjects: []string{"dlq.t.>"}}, func(_ context.Context, m natsx.Message) error {
			mu.Lock()
			dead[string(m.Data)]++
			mu.Unlock()
			return nil
		})
	}()
	eventually(t, "two dead letters", func() bool { mu.Lock(); defer mu.Unlock(); return len(dead) == 2 })
	if flaky.Load() != 2 || poison.Load() != 3 || broken.Load() != 1 {
		t.Fatalf("attempts: flaky=%d poison=%d broken=%d", flaky.Load(), poison.Load(), broken.Load())
	}
}

// consume runs h until the test ends or stop is called. It fails the test when
// the consumer ends with an error.
func consume(t *testing.T, c *natsx.Client, spec natsx.Consumer, h natsx.Handler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Consume(ctx, spec, h) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return stop
}

func stored(t *testing.T, c *natsx.Client, stream string) uint64 {
	t.Helper()
	s, err := c.JS.Stream(t.Context(), stream)
	if err != nil {
		t.Fatal(err)
	}
	return s.CachedInfo().State.Msgs
}

var requests = natsx.Consumer{Stream: "PAYMENTS", Name: "t", Subjects: []string{"payments.requested"}, Concurrency: 4}

func TestAckFreesTheSpace(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	var n atomic.Int32
	consume(t, c, requests, func(context.Context, natsx.Message) error { n.Add(1); return nil })
	for i := range 200 {
		if err := c.Publish(ctx, "payments.requested", fmt.Sprint(i), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "an empty stream", func() bool { return n.Load() == 200 && stored(t, c, "PAYMENTS") == 0 })
}

// A dependency that is away for three seconds must not kill any message.
func TestOutage(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	for i := range 50 {
		if err := c.Publish(ctx, "payments.requested", fmt.Sprint(i), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	back := time.Now().Add(3 * time.Second)
	var n atomic.Int32
	consume(t, c, requests, func(context.Context, natsx.Message) error {
		if time.Now().Before(back) {
			return errors.New("connection refused")
		}
		n.Add(1)
		return nil
	})
	eventually(t, "every message", func() bool { return n.Load() == 50 })
	if dead := stored(t, c, "DLQ"); dead != 0 {
		t.Fatalf("%d dead letters", dead)
	}
}

func TestReplay(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	var fixed atomic.Bool
	ids := make(chan string, 10)
	consume(t, c, requests, func(_ context.Context, m natsx.Message) error {
		ids <- m.ID
		if !fixed.Load() {
			return natsx.Permanent(errors.New("a reason\non two lines"))
		}
		return nil
	})
	if err := c.Publish(ctx, "payments.requested", "evt-1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	// It dies again after the first replay, and must be kept again.
	for seq := range uint64(2) {
		eventually(t, "a dead letter", func() bool { return stored(t, c, "DLQ") == 1 })
		fixed.Store(seq == 1)
		if _, _, err := c.Replay(ctx, seq+1); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		if id := <-ids; id != "evt-1" {
			t.Fatalf("the handler got id %q", id)
		}
	}
	eventually(t, "nothing left", func() bool { return stored(t, c, "DLQ") == 0 && stored(t, c, "PAYMENTS") == 0 })
	if _, _, err := c.Replay(ctx, 2); !errors.Is(err, jetstream.ErrMsgNotFound) {
		t.Fatal(err)
	}
}

// Python and JavaScript read the header by its exact name.
func TestTraceCrossesTheQueue(t *testing.T) {
	testkit.NATS(t)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	ctx, c := connect(t)
	from := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled})
	if err := c.Publish(trace.ContextWithSpanContext(ctx, from), "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	s, err := c.JS.Stream(ctx, "PAYMENTS")
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.GetMsg(ctx, 1)
	if err != nil || len(m.Header["traceparent"]) != 1 {
		t.Fatal(m, err)
	}
	got := make(chan trace.TraceID, 1)
	consume(t, c, requests, func(ctx context.Context, _ natsx.Message) error {
		got <- trace.SpanContextFromContext(ctx).TraceID()
		return nil
	})
	if id := <-got; id != from.TraceID() {
		t.Fatal(id)
	}
}

// Five pods took the message and died. The sixth buries it without running it.
func TestMessageThatKillsPods(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	if err := c.Publish(ctx, "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	cons, err := c.JS.CreateConsumer(ctx, "PAYMENTS", jetstream.ConsumerConfig{Durable: "t", FilterSubjects: requests.Subjects, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 50 * time.Millisecond, MaxDeliver: -1})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := cons.Next(); err != nil {
			t.Fatal(err)
		}
	}
	spec := requests
	spec.MaxDeliver, spec.AckWait = 5, 50*time.Millisecond
	consume(t, c, spec, func(context.Context, natsx.Message) error { t.Error("it ran"); return nil })
	eventually(t, "a dead letter", func() bool { return stored(t, c, "DLQ") == 1 })
}

// The lake writer reads in order and without acks, and buries by itself. When
// it dies before moving on, it buries the same message again.
func TestBuryWithoutAcks(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	if err := c.Publish(ctx, "cdc.payments.payments", "cdc:7", []byte("not json")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		cons, err := c.JS.OrderedConsumer(ctx, "CDC", jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatal(err)
		}
		m, err := cons.Next()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Bury(ctx, "lake-bronze", m, errors.New("bad payload")); err != nil {
			t.Fatal(err)
		}
	}
	if kept, dead := stored(t, c, "CDC"), stored(t, c, "DLQ"); kept != 1 || dead != 1 {
		t.Fatalf("CDC holds %d messages, DLQ %d; want 1 and 1", kept, dead)
	}
	s, err := c.JS.Stream(ctx, "DLQ")
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.GetMsg(ctx, 1)
	if err != nil || m.Subject != "dlq.lake-bronze.cdc.payments.payments" || m.Header.Get(natsx.HeaderDeadID) != "cdc:7" {
		t.Fatal(m, err)
	}
}

func TestPanicIsAFailure(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	var n atomic.Int32
	consume(t, c, requests, func(context.Context, natsx.Message) error {
		if n.Add(1) == 1 {
			panic("bug")
		}
		return nil
	})
	if err := c.Publish(ctx, "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a second try", func() bool { return n.Load() == 2 })
}

// A pod that is stopping finishes the message, sends the ack and starts no other.
func TestStop(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	started := make(chan struct{}, 10)
	var done atomic.Int32
	spec := requests
	spec.Concurrency = 1
	stop := consume(t, c, spec, func(ctx context.Context, _ natsx.Message) error {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
			done.Add(1)
			return nil
		}
	})
	for i := range 3 {
		if err := c.Publish(ctx, "payments.requested", fmt.Sprint(i), []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	<-started
	stop()
	c.Close()
	if done.Load() != 1 || len(started) != 0 {
		t.Fatalf("done %d, started later %d", done.Load(), len(started))
	}
	_, other := connect(t)
	if n := stored(t, other, "PAYMENTS"); n != 2 {
		t.Fatalf("the stream holds %d messages, want 2", n)
	}
}

func TestConsumerDeleted(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	ended := make(chan error, 1)
	go func() {
		ended <- c.Consume(ctx, requests, func(context.Context, natsx.Message) error { return nil })
	}()
	eventually(t, "the consumer", func() bool { return c.JS.DeleteConsumer(ctx, "PAYMENTS", "t") == nil })
	if err := <-ended; err == nil || ctx.Err() != nil {
		t.Fatal(err)
	}
}

// Every pod of a new cluster connects at the same moment.
func TestManyPodsCreateTheStreams(t *testing.T) {
	testkit.NATS(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var pods errgroup.Group
	for range 12 {
		pods.Go(func() error {
			c, err := natsx.Connect(ctx, "test")
			if err == nil {
				c.Close()
			}
			return err
		})
	}
	if err := pods.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestOldPodKeepsNewConfig(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	cfg := natsx.Streams[0]
	cfg.Subjects = append(slices.Clone(cfg.Subjects), "payments.refunded")
	cfg.Metadata = map[string]string{"payments-cluster.version": "99"}
	if _, err := c.JS.UpdateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	ctx, c = connect(t)
	if err := c.Publish(ctx, "payments.refunded", "1", nil); err != nil {
		t.Fatal(err)
	}
}

func TestRefusedConfigFailsAtOnce(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	consume(t, c, requests, func(context.Context, natsx.Message) error { return nil })
	eventually(t, "the consumer", func() bool { _, err := c.JS.Consumer(ctx, "PAYMENTS", "t"); return err == nil })
	// A work queue has one consumer per subject.
	second := requests
	second.Name = "second"
	if err := c.Consume(ctx, second, nil); err == nil || ctx.Err() != nil {
		t.Fatal(err)
	}
}

func TestTooLargeToBury(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	if err := c.Publish(ctx, "payments.requested", "1", make([]byte, 1<<20)); !errors.Is(err, nats.ErrMaxPayload) {
		t.Fatal(err)
	}
}

// deaths counts the dead messages of a consumer that the metrics know.
func deaths(t *testing.T, metrics *sdkmetric.ManualReader, consumer string) (n int64) {
	t.Helper()
	var all metricdata.ResourceMetrics
	if err := metrics.Collect(t.Context(), &all); err != nil {
		t.Fatal(err)
	}
	for _, scope := range all.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "messaging.client.consumed.messages" {
				continue
			}
			for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
				name, _ := p.Attributes.Value("messaging.consumer.group.name")
				if outcome, _ := p.Attributes.Value("outcome"); outcome.AsString() == "dead" && name.AsString() == consumer {
					n += p.Value
				}
			}
		}
	}
	return n
}

// The alert for dead letters reads this metric.
func TestEachDeathCountsOnce(t *testing.T) {
	testkit.NATS(t)
	metrics := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics)))
	ctx, c := connect(t)
	stop := consume(t, c, requests, func(context.Context, natsx.Message) error { return natsx.Permanent(errors.New("no")) })
	if err := c.Publish(ctx, "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a dead letter", func() bool { return stored(t, c, "DLQ") == 1 })
	stop()
	if n := deaths(t, metrics, "t"); n != 1 {
		t.Fatalf("one death counted %d times", n)
	}
	// A reader without acks buries what it reads again.
	if err := c.Publish(ctx, "cdc.payments.payments", "cdc:7", []byte("not json")); err != nil {
		t.Fatal(err)
	}
	var m jetstream.Msg
	for range 2 {
		cons, err := c.JS.OrderedConsumer(ctx, "CDC", jetstream.OrderedConsumerConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if m, err = cons.Next(); err != nil {
			t.Fatal(err)
		}
		if err := c.Bury(ctx, "lake-bronze", m, errors.New("bad payload")); err != nil {
			t.Fatal(err)
		}
	}
	if n := deaths(t, metrics, "lake-bronze"); n != 1 {
		t.Fatalf("one death counted %d times", n)
	}
	// Also when the first answer of the broker gets lost.
	js := c.JS
	c.JS = deaf{js}
	if err := c.Bury(ctx, "unsure", m, errors.New("bad payload")); err == nil {
		t.Fatal("buried without an answer")
	}
	c.JS = js
	if err := c.Bury(ctx, "unsure", m, errors.New("bad payload")); err != nil {
		t.Fatal(err)
	}
	if n := deaths(t, metrics, "unsure"); n != 1 {
		t.Fatalf("one death counted %d times", n)
	}
}

// deaf loses what the broker answers.
type deaf struct{ jetstream.JetStream }

func (d deaf) PublishMsg(ctx context.Context, m *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if _, err := d.JetStream.PublishMsg(ctx, m, opts...); err != nil {
		return nil, err
	}
	return nil, context.DeadlineExceeded
}

// While the dead letter cannot be written, the log is the only place with the
// reason.
func TestFailedBurialLogsTheCause(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	lines := make(chan string, 100)
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(lineWriter(lines), nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	if err := c.JS.DeleteStream(ctx, "DLQ"); err != nil {
		t.Fatal(err)
	}
	consume(t, c, requests, func(context.Context, natsx.Message) error { return natsx.Permanent(errors.New("the real cause")) })
	if err := c.Publish(ctx, "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case line := <-lines:
			if strings.Contains(line, "dead letter not written") {
				if !strings.Contains(line, "the real cause") {
					t.Fatal(line)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("no line")
		}
	}
}

type lineWriter chan<- string

func (w lineWriter) Write(b []byte) (int, error) { w <- string(b); return len(b), nil }

func TestClosedConnectionEndsTheConsumer(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	if err := c.Publish(ctx, "payments.requested", "1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	spec := requests
	spec.Concurrency = 1
	// Closed between two pulls, because one in progress runs until its deadline.
	if err := c.Consume(ctx, spec, func(context.Context, natsx.Message) error { c.NC.Close(); return nil }); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatal(err)
	}
}

// A broker that refuses the login for a while, as when its users are loaded
// again, does not end the connection.
func TestRefusedLogin(t *testing.T) {
	dir, port := t.TempDir(), server.RANDOM_PORT
	broker := func(password string) *server.Server {
		s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: port, NoSigs: true, NoLog: true, JetStream: true, StoreDir: dir,
			JetStreamMaxStore: 256 << 20, Username: "u", Password: password})
		if err != nil {
			t.Fatal(err)
		}
		s.Start()
		if !s.ReadyForConnections(10 * time.Second) {
			t.Fatal("nats did not start")
		}
		port = s.Addr().(*net.TCPAddr).Port
		return s
	}
	stop := func(s *server.Server) { s.Shutdown(); s.WaitForShutdown() }
	s := broker("right")
	t.Setenv("NATS_URL", fmt.Sprintf("nats://u:right@127.0.0.1:%d", port))
	ctx, c := connect(t)
	var refusals atomic.Int32
	c.NC.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrAuthorization) {
			refusals.Add(1)
		}
	})
	stop(s)
	s = broker("another")
	eventually(t, "three refusals", func() bool { return refusals.Load() >= 3 || c.NC.IsClosed() })
	stop(s)
	s = broker("right")
	defer func() { stop(s) }()
	eventually(t, "a message", func() bool { return c.Publish(ctx, "payments.requested", "1", []byte("{}")) == nil })
}

// What failed because the connection was away must not leave later, behind
// newer events.
func TestNothingLeavesAfterItFailed(t *testing.T) {
	s := testkit.NATS(t)
	proxy := testkit.NewProxy(t, s.Addr().String())
	t.Setenv("NATS_URL", "nats://"+proxy.Addr)
	ctx, c := connect(t)
	proxy.Cut()
	eventually(t, "a lost connection", func() bool { return !c.NC.IsConnected() })
	start := time.Now()
	if err := c.Publish(ctx, "payments.requested", "late", []byte("{}")); !errors.Is(err, nats.ErrDisconnected) || time.Since(start) > time.Second {
		t.Fatal(time.Since(start), err)
	}
	proxy.Mend()
	eventually(t, "a new connection", c.NC.IsConnected)
	if err := c.Publish(ctx, "payments.requested", "next", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if n := stored(t, c, "PAYMENTS"); n != 1 {
		t.Fatalf("the stream holds %d messages, want 1", n)
	}
}

func TestPermanentNil(t *testing.T) {
	if natsx.Permanent(nil) != nil {
		t.Fatal("no error became an error")
	}
}

func TestPostgresKit(t *testing.T) {
	testkit.Postgres(t)
	p, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var n int
	if err := p.QueryRow(t.Context(), "select $1::int", 7).Scan(&n); err != nil || n != 7 {
		t.Fatal(n, err)
	}
}
