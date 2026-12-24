package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	scope    = "github.com/kevinbds/nivek-payments-cluster/internal/cdc"
	stream   = "CDC"
	idPrefix = "cdc:"
	ackWait  = 10 * time.Second // for a whole batch
)

// publisher appends to the stream in order. natsx.Publish waits for each
// confirmation; here a batch is in flight, chained by expected sequences: if
// one message is refused the broker refuses all that follow it.
type publisher struct {
	mq     *natsx.Client
	tracer trace.Tracer
	last   uint64 // sequence of the last message of the stream
}

// errEmpty means that the stream never had a message.
var errEmpty = errors.New("the stream is new")

// resume finds out what the stream already has.
func (p *publisher) resume(ctx context.Context) (pos int64, err error) {
	s, err := p.mq.JS.Stream(ctx, stream)
	if err != nil {
		return 0, err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, err
	}
	p.last = info.State.LastSeq
	if p.last == 0 {
		return 0, errEmpty
	}
	// Dead letters that were replayed have other ids. Look behind them, but not
	// forever: without an answer the saved position rules, and the worst that
	// can happen is to publish some changes again.
	for seq := p.last; seq >= max(info.State.FirstSeq, 1) && p.last-seq < 100; seq-- {
		m, err := s.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if id, ok := strings.CutPrefix(m.Header.Get(jetstream.MsgIDHeader), idPrefix); ok {
			return strconv.ParseInt(id, 10, 64)
		}
	}
	return 0, nil
}

// publish returns the position of the last change that the stream confirmed.
// After an error the caller must resume, because more may have arrived.
func (p *publisher) publish(ctx context.Context, records []Record) (int64, error) {
	pending := make([]jetstream.PubAckFuture, 0, len(records))
	spans := make([]trace.Span, 0, len(records))
	defer func() {
		for _, s := range spans {
			s.End()
		}
	}()
	var failed error
	for i, r := range records {
		b, err := json.Marshal(r.Change)
		if err != nil {
			return 0, err
		}
		subject := "cdc." + r.Source.Schema + "." + r.Source.Table
		m := &nats.Msg{Subject: subject, Data: b, Header: nats.Header{}}
		m.Header.Set(jetstream.MsgIDHeader, idPrefix+strconv.FormatInt(r.Source.LSN, 10))
		span := trace.SpanFromContext(context.Background())
		if r.Traceparent != "" {
			// Continues the request that made the change, not this loop.
			from := otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": r.Traceparent})
			from, span = p.tracer.Start(from, "publish "+subject, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
				attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", subject), attribute.String("cdc.op", r.Op),
				attribute.Int64("cdc.position", r.Source.LSN), attribute.Int64("cdc.transaction", txid(r)),
				attribute.String("code.function.name", "cdc.(*publisher).publish"), attribute.String("code.file.path", "internal/cdc/publisher.go")))
			// Not HeaderCarrier: names are case-sensitive in the queue.
			own := propagation.MapCarrier{}
			otel.GetTextMapPropagator().Inject(from, own)
			for k, v := range own {
				m.Header.Set(k, v)
			}
		}
		spans = append(spans, span)
		f, err := p.mq.JS.PublishMsgAsync(m, jetstream.WithExpectLastSequence(p.last+uint64(i)))
		if err != nil {
			failed = err
			break
		}
		pending = append(pending, f)
	}
	var pos int64
	patience := time.NewTimer(ackWait)
	defer patience.Stop()
	for i, f := range pending {
		select {
		case <-ctx.Done():
			return pos, ctx.Err()
		case <-patience.C:
			return pos, errors.New("the queue did not confirm in time")
		case err := <-f.Err():
			spans[i].SetStatus(codes.Error, err.Error())
			return pos, err
		case ack := <-f.Ok():
			pos = records[i].Source.LSN
			if !ack.Duplicate {
				p.last = ack.Sequence
			}
		}
	}
	return pos, failed
}

func txid(r Record) int64 { n, _ := strconv.ParseInt(r.Source.TxID, 10, 64); return n }
