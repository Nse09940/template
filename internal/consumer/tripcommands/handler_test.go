package tripcommands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/Nse09940/template/internal/infra/kafka"
	"github.com/Nse09940/template/internal/model"
)

func TestHandleValidAndDuplicateCommand(t *testing.T) {
	t.Parallel()
	handler, create, _ := testHandler(t)
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	record := commandRecord(id, user, driver)
	input := model.CreateInput{UserID: user, DriverID: driver, EndPoint: model.Coordinates{Latitude: 30, Longitude: 40}}
	gomock.InOrder(
		create.EXPECT().CreateCommand(gomock.Any(), id, input).Return(false, nil),
		create.EXPECT().CreateCommand(gomock.Any(), id, input).Return(true, nil),
	)
	for range 2 {
		if err := handler.Handle(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDeadLetterKeepsPayloadAndOriginalMetadata(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		body    string
		reason  string
		publish error
	}{
		{name: "invalid JSON", body: "{invalid", reason: "invalid_json"},
		{name: "invalid command", body: "{}", reason: "invalid_command"},
		{name: "unavailable DLQ", body: "{invalid", reason: "invalid_json", publish: errors.New("DLQ unavailable")},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			handler, create, broker := testHandler(t)
			id, user, driver := uuid.New(), uuid.New(), uuid.New()
			record := &kgo.Record{
				Topic: "trip.commands.v1", Key: []byte(driver.String()), Value: []byte(test.body),
				Partition: 2, Offset: 14, Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
			}
			broker.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *kgo.Record) error {
				if got.Topic != "trip.commands.v1.dlq" || !bytes.Equal(got.Value, record.Value) || !bytes.Equal(got.Key, record.Key) {
					t.Fatalf("bad DLQ record: %+v", got)
				}
				headers := kafka.Headers{Record: got}
				for key, value := range map[string]string{
					"dlq.reason": test.reason, "dlq.original_topic": record.Topic, "dlq.original_partition": "2",
					"dlq.original_offset": "14", "content-type": "application/json",
				} {
					if headers.Get(key) != value {
						t.Fatalf("header %s=%q, want %q", key, headers.Get(key), value)
					}
				}
				if headers.Get("dlq.error") == "" {
					t.Fatal("missing error header")
				}
				if _, err := time.Parse(time.RFC3339Nano, headers.Get("dlq.occurred_at")); err != nil {
					t.Fatal(err)
				}
				return test.publish
			})
			if err := handler.Handle(t.Context(), record); !errors.Is(err, test.publish) {
				t.Fatalf("process malformed command: %v", err)
			}
			if test.publish == nil {
				create.EXPECT().CreateCommand(gomock.Any(), id, gomock.Any()).Return(false, nil)
				if err := handler.Handle(t.Context(), commandRecord(id, user, driver)); err != nil {
					t.Fatalf("following command failed: %v", err)
				}
			}
		})
	}
}

func commandRecord(id, user, driver uuid.UUID) *kgo.Record {
	return &kgo.Record{
		Topic: "trip.commands.v1", Key: []byte(driver.String()),
		Value: fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,
			"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":30,"longitude":40},
			"price":0,"issued_at":"2026-08-24T12:00:00Z","future_field":true}`, id, user, driver),
	}
}

func testHandler(t *testing.T) (*Handler, *Mockcreator, *Mockbroker) {
	t.Helper()
	ctrl := gomock.NewController(t)
	create, broker := NewMockcreator(ctrl), NewMockbroker(ctrl)
	handler, err := New(create, broker, "trip.commands.v1.dlq", slog.New(slog.DiscardHandler),
		tracenoop.NewTracerProvider().Tracer("test"), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return handler, create, broker
}
