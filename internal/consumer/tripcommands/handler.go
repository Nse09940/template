package tripcommands

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Nse09940/template/internal/infra/kafka"
	"github.com/Nse09940/template/internal/model"
)

//go:generate go run go.uber.org/mock/mockgen -source=handler.go -destination=mocks_test.go -package=tripcommands
type creator interface {
	CreateCommand(ctx context.Context, commandID uuid.UUID, input model.CreateInput) (bool, error)
}

type broker interface {
	Publish(ctx context.Context, record *kgo.Record) error
}

type Handler struct {
	usecase  creator
	broker   broker
	dlqTopic string
	logger   *slog.Logger
	tracer   trace.Tracer
	consumed metric.Int64Counter
}

func New(usecase creator, broker broker, dlqTopic string, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Handler, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, err
	}
	return &Handler{usecase: usecase, broker: broker, dlqTopic: dlqTopic, logger: logger, tracer: tracer, consumed: consumed}, nil
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	ctx = propagation.TraceContext{}.Extract(ctx, kafka.Headers{Record: record})
	ctx, span := h.tracer.Start(ctx, "consume "+record.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()

	result, reason, err := h.process(ctx, record)
	if err != nil {
		span.SetStatus(codes.Error, reason)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := h.deadLetter(ctx, record, reason, err); err != nil {
			return err
		}
		result = "dlq"
	}
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (h *Handler) process(ctx context.Context, record *kgo.Record) (result, reason string, err error) {
	command, err := readCommand(record.Value)
	if err != nil {
		return "", "invalid_json", err
	}
	input, err := command.input(record.Key)
	if err != nil {
		return "", "invalid_command", err
	}
	duplicate, err := h.usecase.CreateCommand(ctx, command.CommandID, input)
	if err != nil {
		return "", "processing_failed", err
	}
	if duplicate {
		return "duplicate", "", nil
	}
	return "ok", "", nil
}

func (h *Handler) deadLetter(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	copy := &kgo.Record{
		Topic: h.dlqTopic, Key: record.Key, Value: record.Value, Headers: slices.Clone(record.Headers),
	}
	headers := kafka.Headers{Record: copy}
	headers.Set("dlq.reason", reason)
	headers.Set("dlq.error", cause.Error())
	headers.Set("dlq.original_topic", record.Topic)
	headers.Set("dlq.original_partition", strconv.FormatInt(int64(record.Partition), 10))
	headers.Set("dlq.original_offset", strconv.FormatInt(record.Offset, 10))
	headers.Set("dlq.occurred_at", time.Now().UTC().Format(time.RFC3339Nano))
	if err := h.broker.Publish(ctx, copy); err != nil {
		return fmt.Errorf("send command %s[%d]@%d to DLQ: %w", record.Topic, record.Partition, record.Offset, err)
	}
	h.logger.ErrorContext(ctx, "trip command sent to DLQ", "reason", reason,
		"topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	return nil
}
