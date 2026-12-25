//go:build !js

package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The number comes from the monitoring endpoint of a real broker.
func TestPendingFromTheBroker(t *testing.T) {
	broker := testkit.NATS(t)
	mux := http.NewServeMux()
	mux.HandleFunc("/jsz", broker.HandleJsz)
	monitor := httptest.NewServer(mux)
	defer monitor.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	t.Setenv("NATS_MONITOR_URL", monitor.URL)
	pending := brokerPending(client)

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
	// The broker counts what was published in the background.
	expect := func(want int64) {
		t.Helper()
		n, err := pending(ctx, "PAYMENTS", "ledger")
		for end := time.Now().Add(5 * time.Second); (err != nil || n != want) && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			n, err = pending(ctx, "PAYMENTS", "ledger")
		}
		if err != nil || n != want {
			t.Errorf("got %d, %v, want %d", n, err, want)
		}
	}
	expect(7) // messages in progress are still work
	for _, m := range messages {
		if err := m.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
	}
	expect(4)
	t.Setenv("NATS_MONITOR_URL", monitor.URL+"/")
	if n, err := brokerPending(client)(ctx, "PAYMENTS", "ledger"); err != nil || n != 4 {
		t.Errorf("with a slash at the end of the address: got %d, %v", n, err)
	}
}
