package kafka

import (
	"context"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kadm"
	"go.opentelemetry.io/otel/metric"
)

func (p *Producer) ObserveLag(meter metric.Meter, logger *slog.Logger, group, topic string) (metric.Registration, error) {
	admin := kadm.NewClient(p.client)
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, p.timeout)
		defer cancel()
		lags, err := admin.Lag(ctx, group)
		if err == nil {
			entry := lags[group]
			err = entry.Error()
			if result, ok := entry.Lag.TotalByTopic()[topic]; ok && err == nil {
				observer.ObserveInt64(gauge, result.Lag)
			}
		}
		if err != nil {
			logger.DebugContext(ctx, "read Kafka consumer lag", "error", err, "group", group)
		}
		return nil
	}, gauge)
}
