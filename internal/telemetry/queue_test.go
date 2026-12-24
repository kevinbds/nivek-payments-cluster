//go:build !js

package telemetry

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The real broker with the real streams, so a change in its JSON shows here.
func TestQueueMetrics(t *testing.T) {
	broker := testkit.NATS(t)
	monitor := httptest.NewServer(http.HandlerFunc(broker.HandleJsz))
	defer monitor.Close()
	q, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	now := time.Now()
	l := newLab(t, Config{QueueURL: monitor.URL, Now: func() time.Time { return now }})
	js := q.JS
	for i := range 5 {
		if err := q.Publish(t.Context(), "payments.approved", fmt.Sprint(i), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	cons, err := js.CreateOrUpdateConsumer(t.Context(), "PAYMENTS", jetstream.ConsumerConfig{Durable: "ledger", FilterSubject: "payments.approved", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateConsumer(t.Context(), "CDC", jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy}); err != nil { // no fixed name
		t.Fatal(err)
	}
	// Two are being handled, one is done, two wait: four are still work.
	batch, err := cons.Fetch(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := (<-batch.Messages()).DoubleAck(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.s.readQueue(t.Context())
	for expr, want := range map[string]string{
		`nats_consumer_pending{stream="PAYMENTS", consumer="ledger"}`: "4",
		`count(nats_consumer_pending)`:                                "1",
		`nats_stream_messages{stream="PAYMENTS"}`:                     "4",
		`nats_stream_last_sequence{stream="PAYMENTS"}`:                "5",
		`count(nats_stream_limit_bytes{discard="new"})`:               "5",
		`nats_stream_limit_bytes{stream="OUTCOMES", discard="old"}`:   fmt.Sprint(8 << 20),
		`up{job="nats"}`: "1",
	} {
		if got, _ := l.value(expr); got != want {
			t.Errorf("%s = %s, want %s", expr, got, want)
		}
	}

	firing := func() (out []string) {
		l.s.rules.Tick(t.Context(), now)
		for _, a := range l.s.rules.Alerts() {
			if a.State == "firing" {
				out = append(out, a.Labels.Get("alertname")+" "+a.Labels.Get("stream"))
			}
		}
		return out
	}
	if got := firing(); len(got) != 0 {
		t.Errorf("nothing is wrong, but %v", got)
	}
	// Dead letters until the warning, which has to come before the stream refuses.
	payload := make([]byte, 512<<10)
	for i := 0; ; i++ {
		if _, err := js.PublishMsg(t.Context(), &nats.Msg{Subject: "dlq.ledger.payments.approved", Data: payload}); err != nil {
			t.Fatalf("the stream was full after %d messages, before any warning: %v", i, err)
		}
		now = now.Add(collectEvery)
		l.s.readQueue(t.Context())
		now = now.Add(collectEvery)
		if slices.Contains(firing(), "StreamFillingUp DLQ") {
			break
		}
	}

	monitor.Close()
	for range 12 {
		now = now.Add(collectEvery)
		l.s.readQueue(t.Context())
		l.s.series.Maintain()
		firing()
	}
	if got := firing(); !slices.Contains(got, "QueueUnreachable ") {
		t.Errorf("the queue is gone, but only %v", got)
	}
	var a promAnswer
	if l.get("/api/v1/query?query=nats_consumer_pending", &a); len(a.Data.Result) != 0 {
		t.Errorf("an old number is repeated: %+v", a.Data.Result)
	}
}
