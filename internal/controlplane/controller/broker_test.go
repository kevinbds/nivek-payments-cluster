//go:build !js

package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The number comes from the monitoring endpoint of a real broker.
func TestPendingFromTheBroker(t *testing.T) {
	broker := testkit.NATS(t)
	monitor := httptest.NewServer(http.HandlerFunc(broker.HandleJsz))
	defer monitor.Close()
	t.Setenv("NATS_MONITOR_URL", monitor.URL)
	pending := brokerPending(monitor.Client())

	nc, err := nats.Connect(broker.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "PAYMENTS", Subjects: []string{"payments.>"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pending(ctx, "PAYMENTS", "ledger"); err == nil {
		t.Error("a consumer that does not exist is an error, not zero")
	}
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "ledger", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	for range 7 {
		if _, err := js.Publish(ctx, "payments.approved", nil); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := consumer.Fetch(3)
	if err != nil {
		t.Fatal(err)
	}
	var messages []jetstream.Msg
	for m := range batch.Messages() {
		messages = append(messages, m)
	}
	if n, err := pending(ctx, "PAYMENTS", "ledger"); err != nil || n != 7 {
		t.Errorf("messages in progress are still work: got %d, %v", n, err)
	}
	for _, m := range messages {
		if err := m.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := pending(ctx, "PAYMENTS", "ledger"); err != nil || n != 4 {
		t.Errorf("got %d, %v", n, err)
	}
}
