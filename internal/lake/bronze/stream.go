package bronze

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	streamName   = "CDC"
	consumerName = "lake-bronze"
)

// Stream moves the queue into the lake in micro-batches: a commit costs the
// same for one row and for a thousand.
type Stream struct {
	MQ      *natsx.Client
	Catalog *iceberg.Catalog
	Rows    int           // the most messages of a batch
	Bytes   int           // the largest batch, except for a single message
	Wait    time.Duration // how long a change waits for others when the stream is quiet
	MaxWait time.Duration // the same while the stream stays busy; not used when below Wait

	Committed atomic.Int64  // rows
	Position  atomic.Uint64 // last sequence committed

	batch     sync.Mutex // held from the first commit of a batch to the last
	tables    tables
	tracer    trace.Tracer
	rows      metric.Int64Counter
	freshness metric.Float64Histogram
}

// Run blocks until ctx ends. The batch in progress is finished first.
func (s *Stream) Run(ctx context.Context) {
	s.tables.catalog = s.Catalog
	s.tracer = otel.Tracer(scope)
	m := otel.Meter(scope)
	s.rows, _ = m.Int64Counter("lake.bronze.rows", metric.WithDescription("Rows committed to bronze tables"))
	s.freshness, _ = m.Float64Histogram("lake.freshness", metric.WithUnit("s"),
		metric.WithDescription("From the change in the database to the commit in the lake"),
		metric.WithExplicitBucketBoundaries(.1, .25, .5, 1, 1.5, 2, 3, 5, 10, 30, 60, 300))
	for wait := 100 * time.Millisecond; ctx.Err() == nil; {
		before := s.Committed.Load()
		err := s.read(ctx)
		if ctx.Err() != nil {
			return
		}
		if s.Committed.Load() > before {
			wait = 100 * time.Millisecond
		}
		slog.WarnContext(ctx, "starting again from the first message of the stream", "wait", wait.String(), "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, 10*time.Second)
	}
}

// reader is one pass over the stream. Any error ends it, and the next one
// finds out from the tables what is left to do.
type reader struct {
	*Stream
	st   jetstream.Stream
	cons jetstream.Consumer
	next uint64 // sequence that the consumer gives to its next delivery
	wait time.Duration

	mu sync.Mutex
	at map[string]*cursor // by table
}

// cursor is what this pass knows about a table.
type cursor struct {
	table  *iceberg.Table
	stored position // what the last snapshot says
	skip   uint64   // messages up to here are in the table
}

func (s *Stream) read(ctx context.Context) error {
	st, err := s.MQ.JS.Stream(ctx, streamName)
	if err != nil {
		return err
	}
	// In memory, so it dies with the broker: after a restart the stream may
	// have lost its end, and the positions must be checked again.
	cons, err := st.CreateConsumer(ctx, jetstream.ConsumerConfig{Name: consumerName + "-" + uuid.NewString()[:8], FilterSubject: "cdc.>",
		DeliverPolicy: jetstream.DeliverAllPolicy, AckPolicy: jetstream.AckNonePolicy, MemoryStorage: true, InactiveThreshold: time.Minute})
	if err != nil {
		return err
	}
	defer func() {
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = st.DeleteConsumer(end, cons.CachedInfo().Name)
	}()
	r := &reader{Stream: s, st: st, cons: cons, next: 1, wait: s.Wait, at: map[string]*cursor{}}
	for {
		msgs, err := r.pull(ctx)
		if len(msgs) > 0 {
			// Finish what was received even when the pod is stopping.
			if err := r.commit(context.WithoutCancel(ctx), msgs); err != nil {
				return err
			}
		}
		if err != nil || ctx.Err() != nil {
			return err
		}
	}
}

// Between runs f while no batch is being committed. The tables of a batch are
// separate commits, and a reader that looks in the middle would see a transfer
// without its payment.
func (s *Stream) Between(f func()) {
	s.batch.Lock()
	defer s.batch.Unlock()
	f()
}

// received is a message with its place in the stream.
type received struct {
	jetstream.Msg
	position
}

// busyBatch is about five payments. One alone makes some fifteen changes.
const busyBatch = 50

// waitAfter is how long the batch after one with n messages stays open. A
// commit costs the same for a few rows and for many, and most of it is the
// flushes of the object store, so a busy stream gets fewer and larger ones. A
// single payment still arrives after Wait.
func (s *Stream) waitAfter(n int, wait time.Duration) time.Duration {
	if n < busyBatch {
		return s.Wait
	}
	return max(min(wait*2, s.MaxWait), s.Wait)
}

// pull waits for a first message and then takes what arrives until the batch
// is full or that message has waited enough, so the size follows the load.
func (r *reader) pull(ctx context.Context) (msgs []received, err error) {
	if msgs, err = r.fetch(nil, 1, jetstream.FetchContext(ctx)); err != nil || len(msgs) == 0 {
		return msgs, err
	}
	for limit := time.Now().Add(r.wait); len(msgs) < r.Rows && ctx.Err() == nil; {
		// In turns, because a fetch with a time limit does not see ctx.
		start, turn := time.Now(), min(time.Until(limit), time.Second)
		if turn <= 0 {
			break
		}
		size := 0
		for _, m := range msgs {
			size += len(m.Data())
		}
		if size >= r.Bytes {
			break
		}
		if msgs, err = r.fetch(msgs, r.Rows-len(msgs), jetstream.FetchMaxBytes(r.Bytes-size), jetstream.FetchMaxWait(turn)); err != nil {
			return msgs, err
		}
		if time.Since(start) < turn {
			break // it came back early because the batch is full
		}
	}
	r.wait = r.waitAfter(len(msgs), r.wait)
	return msgs, nil
}

func (r *reader) fetch(msgs []received, n int, opts ...jetstream.FetchOpt) ([]received, error) {
	got, err := r.cons.Fetch(n, opts...)
	if err != nil {
		return msgs, err
	}
	for m := range got.Messages() {
		meta, err := m.Metadata()
		if err != nil {
			return msgs, err
		}
		// Without acknowledgements the broker does not send a message twice, so
		// one lost on the way must be noticed here, before the purge.
		if meta.Sequence.Consumer != r.next {
			return msgs, fmt.Errorf("delivery %d arrived instead of %d", meta.Sequence.Consumer, r.next)
		}
		r.next++
		msgs = append(msgs, received{m, position{meta.Sequence.Stream, m.Headers().Get(jetstream.MsgIDHeader)}})
	}
	return msgs, got.Error()
}

// commit writes the tables of a batch side by side and purges the stream when
// all of them are done.
func (r *reader) commit(ctx context.Context, msgs []received) (err error) {
	ctx, span := r.tracer.Start(ctx, "bronze batch", trace.WithAttributes(attribute.Int("messaging.batch.message_count", len(msgs)),
		attribute.String("code.function.name", "bronze.(*reader).commit"), attribute.String("code.file.path", "internal/lake/bronze/stream.go")))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	groups := map[string][]message{}
	for _, m := range msgs {
		table, c, err := decode(m.Subject(), m.Data())
		if err != nil {
			slog.ErrorContext(ctx, "message is not a change", "subject", m.Subject(), "sequence", m.seq, "err", err)
			if err := r.MQ.Bury(ctx, consumerName, m.Msg, err); err != nil {
				return fmt.Errorf("dead letter: %w", err)
			}
			continue
		}
		c.seq = m.seq
		c.from = trace.SpanContextFromContext(natsx.Extract(context.Background(), m.Headers()))
		groups[table] = append(groups[table], c)
	}
	last := msgs[len(msgs)-1].position
	r.batch.Lock()
	defer r.batch.Unlock()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed error
	written := 0
	for table, rows := range groups {
		wg.Go(func() {
			n, err := r.write(ctx, table, rows, last)
			mu.Lock()
			defer mu.Unlock()
			failed, written = errors.Join(failed, err), written+n
		})
	}
	wg.Wait()
	if failed != nil {
		return failed
	}
	r.Committed.Add(int64(written))
	r.Position.Store(last.seq)
	// The purge is the acknowledgement. It keeps the last message, whose id
	// proves the position of the tables, and where cdc finds its own. It also
	// runs when every row was in the lake already: whoever wrote them may have
	// died before its purge, or lost another table of the batch. A stream that
	// was created again meanwhile has other messages under these numbers.
	if ok, err := r.valid(ctx, last); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("the stream does not have message %d of this batch anymore", last.seq)
	}
	return r.st.Purge(ctx, jetstream.WithPurgeSequence(last.seq))
}

func (r *reader) write(ctx context.Context, table string, rows []message, last position) (int, error) {
	c, err := r.cursor(ctx, table)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", table, err)
	}
	for len(rows) > 0 && rows[0].seq <= c.skip {
		rows = rows[1:]
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if err := appendChanges(ctx, c.table, rows, c.stored, last); err != nil {
		return 0, fmt.Errorf("%s: %w", table, err)
	}
	c.stored, c.skip = last, last.seq
	attrs := metric.WithAttributes(attribute.String("lake.table", table))
	r.rows.Add(ctx, int64(len(rows)), attrs)
	r.freshness.Record(ctx, time.Since(time.UnixMilli(rows[0].TsMS)).Seconds(), attrs)
	return len(rows), nil
}

// cursor opens a table and decides whether its position counts.
func (r *reader) cursor(ctx context.Context, name string) (*cursor, error) {
	r.mu.Lock()
	c := r.at[name]
	r.mu.Unlock()
	if c != nil {
		return c, nil
	}
	t, err := r.tables.open(ctx, name, changeCols)
	if err != nil {
		return nil, err
	}
	c = &cursor{table: t, stored: positionOf(t.Metadata().Current())}
	if c.stored.seq > 0 && c.stored.id != "" {
		if ok, err := r.valid(ctx, c.stored); err != nil {
			return nil, err
		} else if ok {
			c.skip = c.stored.seq
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.at[name] = c
	return c, nil
}

// valid tells if a position still means what it did when its message arrived.
func (r *reader) valid(ctx context.Context, p position) (bool, error) {
	m, err := r.st.GetMsg(ctx, p.seq)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		// If it was purged, so were the messages before it, and a purge comes
		// after the commit of every table. This pass may still hold some that
		// it received earlier.
		info, err := r.st.Info(ctx)
		return err == nil && info.State.FirstSeq > p.seq, err
	}
	return err == nil && m.Header.Get(jetstream.MsgIDHeader) == p.id, err
}
