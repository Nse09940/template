package tripevents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/Nse09940/template/internal/infra/kafka"
	"github.com/Nse09940/template/internal/model"
)

func TestPublishCompleted(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		result string
		err    error
	}{
		{result: "ok"},
		{result: "error", err: errors.New("broker unavailable")},
	} {
		t.Run(test.result, func(t *testing.T) {
			t.Parallel()
			const topic = "trip.events.v1"
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			var log bytes.Buffer
			broker := NewMockbroker(gomock.NewController(t))
			producer, err := New(broker, topic, slog.New(slog.NewJSONHandler(&log, nil)), mp.Meter("test"))
			if err != nil {
				t.Fatal(err)
			}
			started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.FixedZone("test", 3*60*60))
			finished := started.Add(time.Minute)
			trip := model.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450, StartedAt: started, FinishedAt: &finished}
			broker.EXPECT().Publish(t.Context(), gomock.Any()).DoAndReturn(func(_ context.Context, record *kgo.Record) error {
				var event tripCompletedEvent
				if err := json.Unmarshal(record.Value, &event); err != nil {
					t.Fatal(err)
				}
				headers := kafka.Headers{Record: record}
				if record.Topic != topic || string(record.Key) != trip.ID.String() ||
					headers.Get("event_type") != "trip.completed" || headers.Get("content-type") != "application/json" ||
					headers.Get("event_id") != event.EventID.String() || event.EventID == uuid.Nil {
					t.Fatalf("unexpected record: %+v", record)
				}
				if event.TripID != trip.ID || event.UserID != trip.UserID || event.DriverID != trip.DriverID ||
					event.EventType != "trip.completed" || event.Price != trip.Price ||
					event.StartedAt != started.UTC() || event.FinishedAt != finished.UTC() || event.OccurredAt.IsZero() {
					t.Fatalf("unexpected event: %+v", event)
				}
				return test.err
			})
			producer.PublishCompleted(t.Context(), trip)
			if (test.err != nil) != strings.Contains(log.String(), `"level":"ERROR"`) {
				t.Fatalf("unexpected log: %s", &log)
			}
			var metrics metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &metrics); err != nil {
				t.Fatal(err)
			}
			assertPublishMetric(t, metrics, test.result)
		})
	}
}

func assertPublishMetric(t *testing.T, metrics metricdata.ResourceMetrics, result string) {
	t.Helper()
	for _, scope := range metrics.ScopeMetrics {
		for _, data := range scope.Metrics {
			if data.Name != "tripgo.events.published" {
				continue
			}
			for _, point := range data.Data.(metricdata.Sum[int64]).DataPoints {
				if value, ok := point.Attributes.Value("result"); ok && value.AsString() == result && point.Value == 1 {
					return
				}
			}
		}
	}
	t.Fatalf("missing published counter with result %q: %+v", result, metrics)
}
