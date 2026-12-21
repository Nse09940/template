package tripevents

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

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

type Producer struct {
	broker    broker
	topic     string
	logger    *slog.Logger
	published metric.Int64Counter
}

func New(broker broker, topic string, logger *slog.Logger, meter metric.Meter) (*Producer, error) {
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, err
	}
	return &Producer{broker: broker, topic: topic, logger: logger, published: published}, nil
}

func (p *Producer) PublishCompleted(ctx context.Context, trip model.Trip) {
	event := tripCompletedEvent{
		EventID: uuid.New(), EventType: completedType, TripID: trip.ID,
		UserID: trip.UserID, DriverID: trip.DriverID, Price: trip.Price,
		StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err == nil {
		err = p.broker.Publish(ctx, &kgo.Record{
			Topic: p.topic,
			Key:   []byte(event.TripID.String()),
			Value: body,
			Headers: []kgo.RecordHeader{
				{Key: "event_type", Value: []byte(completedType)},
				{Key: "event_id", Value: []byte(event.EventID.String())},
				{Key: "content-type", Value: []byte("application/json")},
			},
		})
	}
	result := "ok"
	if err != nil {
		p.logger.ErrorContext(ctx, "publish trip completed event failed",
			"trip_id", event.TripID, "event_id", event.EventID, "error", err)
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", completedType), attribute.String("result", result),
	))
}
