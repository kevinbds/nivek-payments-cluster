//go:build !js

package bronze

import (
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Rows are missing from the lake, and the alert for dead letters reads this
// metric.
func TestDeadLettersAreCounted(t *testing.T) {
	testkit.NATS(t)
	metrics := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics)))
	s := newStream(t, laketest.Store(t, nil))
	publish(t, s.MQ, "cdc.payments.t", "cdc:1", []byte("not a change"))
	change(t, s.MQ, "t", 2, "c", `{"id":2}`)
	flush(t, s.MQ)
	stop := start(t, s)
	eventually(t, "a commit", drained(t, s.MQ))
	stop()
	var all metricdata.ResourceMetrics
	if err := metrics.Collect(t.Context(), &all); err != nil {
		t.Fatal(err)
	}
	for _, scope := range all.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "messaging.client.consumed.messages" {
				continue
			}
			points := m.Data.(metricdata.Sum[int64]).DataPoints
			want := attribute.NewSet(attribute.String("messaging.consumer.group.name", consumerName),
				attribute.String("messaging.destination.name", "cdc.payments.t"), attribute.String("outcome", "dead"))
			if len(points) != 1 || points[0].Value != 1 || points[0].Attributes != want {
				t.Fatalf("%+v", points)
			}
			return
		}
	}
	t.Fatal("nobody counted the dead letter")
}
