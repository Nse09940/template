package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Nse09940/template/internal/infra/retry"
)

type Producer struct {
	client         *kgo.Client
	timeout        time.Duration
	attemptTimeout time.Duration
	retries        *retry.Policy
	tracer         trace.Tracer
	duration       metric.Float64Histogram
}

func NewProducer(brokers []string, timeout, attemptTimeout time.Duration,
	retries *retry.Policy, tracer trace.Tracer, meter metric.Meter,
) (*Producer, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...),
		kgo.ProduceRequestTimeout(max(100*time.Millisecond, attemptTimeout)), kgo.RequestTimeoutOverhead(timeout),
		kgo.RecordDeliveryTimeout(max(time.Second, attemptTimeout)), kgo.RecordRetries(0), kgo.UnknownTopicRetries(0),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{
		client: client, timeout: timeout, attemptTimeout: attemptTimeout,
		retries: retries, tracer: tracer, duration: duration,
	}, nil
}

func (p *Producer) Publish(ctx context.Context, record *kgo.Record) error {
	topic := record.Topic
	destination := attribute.String("messaging.destination.name", topic)
	ctx, span := p.tracer.Start(ctx, "publish "+topic,
		trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(destination))
	defer span.End()
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	started := time.Now()
	err := p.retries.Do(ctx, isRetryablePublishError, func(ctx context.Context) error {
		return p.publishOnce(ctx, record)
	})
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Kafka publish failed")
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

func (p *Producer) publishOnce(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.attemptTimeout)
	defer cancel()
	// franz-go owns and can still mutate a record after this attempt times out.
	attempt := *record
	attempt.Headers = slices.Clone(record.Headers)
	propagation.TraceContext{}.Inject(ctx, Headers{Record: &attempt})
	ack := make(chan error, 1)
	p.client.TryProduce(ctx, &attempt, func(_ *kgo.Record, err error) { ack <- err })
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func isRetryablePublishError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrMaxBuffered) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var networkErr net.Error
	return kerr.IsRetriable(err) || (errors.As(err, &networkErr) && networkErr.Timeout())
}

func (p *Producer) Close() { p.client.Close() }
