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
	ctx, cancel := context.WithTimeoutCause(ctx, ackWait, errors.New("the queue did not confirm in time"))
	defer cancel()
	acks := make([]jetstream.PubAckFuture, 0, len(records)) // of the changes after done
	spans := make([]trace.Span, 0, len(records))
	defer func() {
		for _, s := range spans {
			s.End()
		}
	}()
	var failed error
	for _, r := range records {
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
		if r.Op == "u" && !p.mq.Fits(m) {
			// The lake needs the values before a change only for a delete.
			r.Before = nil
			if m.Data, err = json.Marshal(r.Change); err != nil {
				return 0, err
			}
		}
		if !p.mq.Fits(m) {
			// A full stream refuses the ones before it, and then all of them come
			// again. The dead letter must not be written each time.
			n, err := p.confirm(ctx, acks, spans[done:])
			done, acks = done+n, acks[:0]
			if err != nil {
				return done, err
			}
			if err := p.leaveOut(ctx, r, m, span); err != nil {
				return done, err
			}
			done++
			continue
		}
		f, err := p.mq.JS.PublishMsgAsync(m, jetstream.WithExpectLastSequence(p.last+uint64(len(acks))))
		if err != nil {
			failed = err
			break
		}
		acks = append(acks, f)
	}
	n, err := p.confirm(ctx, acks, spans[done:])
	if err == nil {
		err = failed
	}
	return done + n, err
}

// confirm waits for the stream and returns how many messages it has.
func (p *publisher) confirm(ctx context.Context, acks []jetstream.PubAckFuture, spans []trace.Span) (n int, err error) {
	for i, f := range acks {
		select {
		case <-ctx.Done():
			return n, context.Cause(ctx)
		case err := <-f.Err():
			spans[i].SetStatus(codes.Error, err.Error())
			return n, err
		case ack := <-f.Ok():
			n++
			p.confirmed++
			if !ack.Duplicate {
				p.last = ack.Sequence
			}
		}
	}
	return n, nil
}

// leaveOut writes a dead letter in place of a change that is too large for the
// stream, without the values, which are what does not fit.
func (p *publisher) leaveOut(ctx context.Context, r Record, m *nats.Msg, span trace.Span) (err error) {
	tooLarge := fmt.Errorf("a change of %d bytes does not fit in a message", len(m.Data))
	span.SetStatus(codes.Error, tooLarge.Error())
	r.Before, r.After = nil, nil
	if m.Data, err = json.Marshal(r.Change); err != nil {
		return err
	}
	if err := p.mq.Discard(ctx, "cdc", m, tooLarge); err != nil {
		return err
	}
	slog.ErrorContext(ctx, "change left out", "table", r.Source.Schema+"."+r.Source.Table, "position", r.Source.LSN, "err", tooLarge)
	return nil
}

func txid(r Record) int64 { n, _ := strconv.ParseInt(r.Source.TxID, 10, 64); return n }
