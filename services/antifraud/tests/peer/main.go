// Command peer is the Go side of the tests of antifraud. It uses
// internal/natsx, as the other services do, so the tests see whether the two
// clients understand each other.
//
//	peer flow <n>   publishes n payments and one broken message, and checks every score and the dead letter
//	peer repeat <n> <decision>  publishes n equal payments of one customer and checks the decision about the last one
//	peer load <n> <customers>   publishes n payments of customers and devices with a full history, and waits until none is left
//
// and only on Linux:
//
//	peer backend <dir> [port]   a real nats-server with the streams of the system, and the telemetry service, until stdin closes.
//	                            Prints their addresses as one line of JSON
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var commands = map[string]func(context.Context, []string) error{"flow": flow, "load": load, "repeat": repeat}

func main() {
	log.SetFlags(0)
	log.SetOutput(os.Stdout)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	if err := commands[os.Args[1]](context.Background(), os.Args[2:]); err != nil {
		log.Fatal(err)
	}
}

type result struct {
	payments.ScoredEvent
	trace, id string
}

func flow(ctx context.Context, args []string) error {
	n, err := strconv.Atoi(args[0])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	q, err := natsx.Connect(ctx, "peer")
	if err != nil {
		return err
	}
	defer q.Close()

	// The last ones come from one device with many customers: card testing.
	const tests = 8
	traces, order := map[string]string{}, []string{}
	start := time.Now()
	for i := range n + tests {
		ev := payments.RequestedEvent{PaymentID: uuid.NewString(), CreatedAt: time.Now(), Request: payments.Request{MerchantID: "shop.1",
			CustomerID: fmt.Sprintf("cust.%d", i), Amount: 5000, Currency: "BRL", Method: "pix", Country: "BR", DeviceID: fmt.Sprintf("phone.%d", i)}}
		if i >= n {
			ev.Method, ev.DeviceID, ev.Amount, ev.Country = "card", "stolen", 150, "RU"
		}
		spanned, span := otel.Tracer("peer").Start(ctx, "test")
		if err := q.PublishJSON(spanned, payments.SubjectRequested, ev.PaymentID, ev); err != nil {
			return err
		}
		span.End()
		traces[ev.PaymentID] = trace.SpanContextFromContext(spanned).TraceID().String()
		order = append(order, ev.PaymentID)
	}
	if err := q.Publish(ctx, payments.SubjectRequested, "broken-1", []byte(`{"payment_id": "x"}`)); err != nil {
		return err
	}

	var mu sync.Mutex
	scores := map[string][]result{}
	done, finish := context.WithCancel(ctx)
	defer finish()
	err = q.Consume(done, natsx.Consumer{Stream: "SCORES", Name: "processor", Subjects: []string{payments.SubjectScored}}, func(ctx context.Context, m natsx.Message) error {
		var r result
		if err := json.Unmarshal(m.Data, &r.ScoredEvent); err != nil {
			return natsx.Permanent(err)
		}
		r.id, r.trace = m.ID, trace.SpanContextFromContext(ctx).TraceID().String()
		mu.Lock()
		defer mu.Unlock()
		scores[r.PaymentID] = append(scores[r.PaymentID], r)
		if len(scores) == len(order) {
			finish()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%d of %d payments were scored: %w", len(scores), len(order), ctx.Err())
	}
	took := time.Since(start)
	for i, id := range order {
		r := scores[id][0]
		switch {
		case len(scores[id]) != 1:
			return fmt.Errorf("payment %s has %d scores", id, len(scores[id]))
		case r.id != "scored:"+id:
			return fmt.Errorf("message id %q", r.id)
		case r.trace != traces[id]:
			return fmt.Errorf("trace %s became %s", traces[id], r.trace)
		case r.Model == "" || r.Score < 0 || r.Score > 1:
			return fmt.Errorf("bad score %+v", r)
		case i < n && r.Decision != "approve":
			return fmt.Errorf("payment %d: %+v", i, r)
		case i == len(order)-1 && (r.Decision != "decline" || len(r.Reasons) == 0):
			return fmt.Errorf("card testing was not found: %+v", r)
		}
	}
	if err := dead(ctx, q); err != nil {
		return err
	}
	last := scores[order[len(order)-1]][0]
	log.Printf("ok: %d payments in %d ms, the last one %s %.3f %s by %s", len(order), took.Milliseconds(), last.Decision, last.Score, strings.Join(last.Reasons, ","), last.Model)
	return nil
}

func repeat(ctx context.Context, args []string) error {
	n, err := strconv.Atoi(args[0])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	q, err := natsx.Connect(ctx, "peer")
	if err != nil {
		return err
	}
	defer q.Close()
	stream, err := q.JS.Stream(ctx, "SCORES")
	if err != nil {
		return err
	}
	for i := range n {
		ev := payments.RequestedEvent{PaymentID: uuid.NewString(), CreatedAt: time.Now(), Request: payments.Request{MerchantID: "shop.1",
			CustomerID: "again", Amount: 7700, Currency: "BRL", Method: "pix", Country: "BR", DeviceID: "again"}}
		if err := q.PublishJSON(ctx, payments.SubjectRequested, ev.PaymentID, ev); err != nil {
			return err
		}
		// One after the other, so the history has a known order.
		var got payments.ScoredEvent
		for got.PaymentID != ev.PaymentID {
			if m, err := stream.GetLastMsgForSubject(ctx, payments.SubjectScored); err == nil {
				if err := json.Unmarshal(m.Data, &got); err != nil {
					return err
				}
			} else if ctx.Err() != nil {
				return fmt.Errorf("payment %d has no score: %w", i, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if i == n-1 {
			log.Printf("%s %.3f %s by %s", got.Decision, got.Score, strings.Join(got.Reasons, ","), got.Model)
			if string(got.Decision) != args[1] {
				return fmt.Errorf("want %s", args[1])
			}
		}
	}
	return nil
}

// load is what costs the most memory: every customer and device has as many
// earlier payments as antifraud remembers.
func load(ctx context.Context, args []string) error {
	n, err := strconv.Atoi(args[0])
	if err != nil {
		return err
	}
	customers, err := strconv.Atoi(args[1])
	if err != nil {
		return err
	}
	q, err := natsx.Connect(ctx, "peer")
	if err != nil {
		return err
	}
	defer q.Close()
	history := func(customer, device string, size int) []byte {
		events := make([][]any, size)
		for i := range events {
			at := float64(time.Now().Add(-time.Duration(size-i)*time.Hour).UnixMilli()) / 1000
			events[i] = []any{at, uuid.NewString(), customer, device, "BR", 5000 + i, "BRL"}
		}
		b, _ := json.Marshal(events)
		return b
	}
	for i := range customers {
		customer, device := fmt.Sprintf("load-%d", i), fmt.Sprintf("device-%d", i)
		for key, value := range map[string][]byte{"customer." + customer: history(customer, device, 32), "device." + device: history(customer, device, 64)} {
			if _, err := q.JS.PublishAsync("$KV.antifraud_velocity."+key, value); err != nil {
				return err
			}
		}
	}
	<-q.JS.PublishAsyncComplete()

	start := time.Now()
	for i := range n {
		ev := payments.RequestedEvent{PaymentID: uuid.NewString(), CreatedAt: time.Now(), Request: payments.Request{MerchantID: "shop.1", Amount: 5000,
			CustomerID: fmt.Sprintf("load-%d", i%customers), DeviceID: fmt.Sprintf("device-%d", i%customers), Currency: "BRL", Method: "card", Country: "BR"}}
		if err := q.PublishJSON(ctx, payments.SubjectRequested, ev.PaymentID, ev); err != nil {
			return err
		}
	}
	published := time.Since(start)
	for {
		stream, err := q.JS.Stream(ctx, "PAYMENTS")
		if err != nil {
			return err
		}
		if stream.CachedInfo().State.Msgs == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	took := time.Since(start)
	log.Printf("ok: %d payments in %d ms, %.0f per second, published in %d ms", n, took.Milliseconds(), float64(n)/took.Seconds(), published.Milliseconds())
	return nil
}

// dead waits for the dead letter of the broken message and checks it.
func dead(ctx context.Context, q *natsx.Client) error {
	stream, err := q.JS.Stream(ctx, "DLQ")
	if err != nil {
		return err
	}
	m, err := stream.GetLastMsgForSubject(ctx, "dlq.antifraud."+payments.SubjectRequested)
	for ; err != nil; m, err = stream.GetLastMsgForSubject(ctx, "dlq.antifraud."+payments.SubjectRequested) {
		if ctx.Err() != nil {
			return fmt.Errorf("no dead letter: %w", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for k, want := range map[string]string{"X-Dead-Id": "broken-1", "X-Dead-Subject": payments.SubjectRequested, "X-Dead-Consumer": "antifraud", "X-Dead-Attempts": "1"} {
		if got := m.Header.Get(k); got != want {
			return fmt.Errorf("dead letter has %s=%q, want %q", k, got, want)
		}
	}
	if m.Header.Get("X-Dead-Reason") == "" || !strings.HasPrefix(m.Header.Get("Nats-Msg-Id"), "antifraud:PAYMENTS:") || string(m.Data) != `{"payment_id": "x"}` {
		return fmt.Errorf("dead letter %v %s", m.Header, m.Data)
	}
	return nil
}
