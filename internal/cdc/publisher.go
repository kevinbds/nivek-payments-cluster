package cdc

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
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

	confirmed int64 // changes, since the start
}

// errEmpty means that the stream never had a message.
var errEmpty = errors.New("the stream is new")

// resume finds out what the stream already has, and returns its last change.
func (p *publisher) resume(ctx context.Context) (last event.Change, err error) {
	s, err := p.mq.JS.Stream(ctx, stream)
	if err != nil {
		return last, err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return last, err
	}
	p.last = info.State.LastSeq
	if p.last == 0 {
		return last, errEmpty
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
			return last, err
		}
		if strings.HasPrefix(m.Header.Get(jetstream.MsgIDHeader), idPrefix) {
			err := json.Unmarshal(m.Data, &last)
			return last, err
		}
	}
	return last, nil
}

// publish returns how many changes are done, in order: the stream confirmed
// them, or a dead letter says that it cannot take them. After an error the
// caller must resume, because more may have arrived.
func (p *publisher) publish(ctx context.Context, records []Record) (done int, err error) {
	acks := make([]jetstream.PubAckFuture, 0, len(records)) // nil for a dead letter
	spans := make([]trace.Span, 0, len(records))
	defer func() {
		for _, s := range spans {
			s.End()
		}
	}()
	var failed error
	next := p.last
	for _, r := range records {
		m, err := p.message(r)
		if err != nil {
			return 0, err
		}
		span := trace.SpanFromContext(context.Background())
		if r.Traceparent != "" {
			// Continues the request that made the change, not this loop.
			from := otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": r.Traceparent})
			from, span = p.tracer.Start(from, "publish "+m.Subject, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
				attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", m.Subject), attribute.String("cdc.op", r.Op),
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
		if !p.mq.Fits(m) {
			tooLarge := fmt.Errorf("a change of %d bytes does not fit in a message", len(m.Data))
			span.SetStatus(codes.Error, tooLarge.Error())
			r.Before, r.After = nil, nil
			if m.Data, err = json.Marshal(r.Change); err != nil {
				return 0, err
			}
			if failed = p.mq.Discard(ctx, "cdc", m, tooLarge); failed != nil {
				break
			}
			slog.ErrorContext(ctx, "change left out", "table", r.Source.Schema+"."+r.Source.Table, "position", r.Source.LSN, "err", tooLarge)
			acks = append(acks, nil)
			continue
		}
		f, err := p.mq.JS.PublishMsgAsync(m, jetstream.WithExpectLastSequence(next))
		if err != nil {
			failed = err
			break
		}
		next++
		acks = append(acks, f)
	}
	limit := time.NewTimer(ackWait)
	defer limit.Stop()
	for i, f := range acks {
		if f != nil {
			select {
			case <-ctx.Done():
				return done, ctx.Err()
			case <-limit.C:
				return done, errors.New("the queue did not confirm in time")
			case err := <-f.Err():
				spans[i].SetStatus(codes.Error, err.Error())
				return done, err
			case ack := <-f.Ok():
				p.confirmed++
				if !ack.Duplicate {
					p.last = ack.Sequence
				}
			}
		}
		done = i + 1
	}
	return done, failed
}

// message leaves out the values before an update when there is no room for
// them. The lake needs them only for a delete.
func (p *publisher) message(r Record) (*nats.Msg, error) {
	m := &nats.Msg{Subject: "cdc." + r.Source.Schema + "." + r.Source.Table, Header: nats.Header{}}
	m.Header.Set(jetstream.MsgIDHeader, idPrefix+strconv.FormatInt(r.Source.LSN, 10))
	var err error
	if m.Data, err = json.Marshal(r.Change); err == nil && r.Op == "u" && !p.mq.Fits(m) {
		r.Before = nil
		m.Data, err = json.Marshal(r.Change)
	}
	return m, err
}

func txid(r Record) int64 { n, _ := strconv.ParseInt(r.Source.TxID, 10, 64); return n }
