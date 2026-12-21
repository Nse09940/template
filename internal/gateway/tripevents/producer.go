package tripevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Nse09940/template/internal/model"
)

const completedType = "trip.completed"

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

//go:generate go run go.uber.org/mock/mockgen -source=producer.go -destination=mocks_test.go -package=tripevents
type broker interface {
	Publish(ctx context.Context, record *kgo.Record) error
}

type outboxStore interface {
	Enqueue(ctx context.Context, event model.OutboxEvent) error
}

type Producer struct {
	broker    broker
	outbox    outboxStore
	topic     string
	logger    *slog.Logger
	published metric.Int64Counter
}

func New(broker broker, outbox outboxStore, topic string, logger *slog.Logger, meter metric.Meter) (*Producer, error) {
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, err
	}
	return &Producer{broker: broker, outbox: outbox, topic: topic, logger: logger, published: published}, nil
}

func (p *Producer) EnqueueCompleted(ctx context.Context, trip model.Trip) error {
	if trip.FinishedAt == nil {
		return errors.New("trip completed event requires a finished trip")
	}
	createdAt := time.Now().UTC()
	event := tripCompletedEvent{
		EventID: uuid.New(), EventType: completedType, TripID: trip.ID,
		UserID: trip.UserID, DriverID: trip.DriverID, Price: trip.Price,
		StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: createdAt,
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode trip completed event: %w", err)
	}
	headers := make(propagation.MapCarrier)
	propagation.TraceContext{}.Inject(ctx, headers)
	return p.outbox.Enqueue(ctx, model.OutboxEvent{
		ID: event.EventID, AggregateType: "trip", AggregateID: event.TripID,
		EventType: event.EventType, Payload: body, CreatedAt: createdAt,
		Traceparent: headers.Get("traceparent"), Tracestate: headers.Get("tracestate"),
	})
}

func (p *Producer) Publish(ctx context.Context, event model.OutboxEvent) error {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{
		"traceparent": event.Traceparent,
		"tracestate":  event.Tracestate,
	})
	err := p.broker.Publish(ctx, &kgo.Record{
		Topic: p.topic,
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	result := "ok"
	if err != nil {
		p.logger.ErrorContext(ctx, "publish outbox event failed",
			"trip_id", event.AggregateID, "event_id", event.ID, "error", err)
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", event.EventType), attribute.String("result", result),
	))
	return err
}
