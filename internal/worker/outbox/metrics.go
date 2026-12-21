package outbox

import (
	"fmt"

	"go.opentelemetry.io/otel/metric"
)

type signals struct {
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func newSignals(meter metric.Meter) (signals, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending", metric.WithUnit("{event}"))
	if err != nil {
		return signals{}, fmt.Errorf("create outbox pending gauge: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}"))
	if err != nil {
		return signals{}, fmt.Errorf("create outbox published counter: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return signals{}, fmt.Errorf("create outbox age histogram: %w", err)
	}
	return signals{pending: pending, published: published, age: age}, nil
}
