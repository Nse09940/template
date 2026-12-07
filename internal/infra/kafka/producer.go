package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type Producer struct {
	client   *kgo.Client
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewProducer(brokers []string, timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (*Producer, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...),
		kgo.ProduceRequestTimeout(timeout), kgo.RequestTimeoutOverhead(timeout),
		kgo.RecordDeliveryTimeout(timeout), kgo.RecordRetries(0), kgo.UnknownTopicRetries(0),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, timeout: timeout, tracer: tracer, duration: duration}, nil
}

func (p *Producer) Publish(ctx context.Context, record *kgo.Record) error {
	topic := record.Topic
	destination := attribute.String("messaging.destination.name", topic)
	ctx, span := p.tracer.Start(ctx, "publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(destination))
	defer span.End()
	propagation.TraceContext{}.Inject(ctx, Headers{Record: record})
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	started := time.Now()
	// A stalled broker must not extend the request past its publish deadline.
	// The buffered acknowledgement also lets the client finish an in-flight call.
	ack := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) { ack <- err })
	var err error
	select {
	case err = <-ack:
	case <-ctx.Done():
		err = ctx.Err()
	}
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Kafka publish failed")
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

func (p *Producer) Close() { p.client.Close() }
