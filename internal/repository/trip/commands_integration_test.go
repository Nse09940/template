//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Nse09940/template/internal/consumer/tripcommands"
	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/infra/kafka"
	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/create"
)

func TestCommandCreatesTripOnceUnderConcurrentDelivery(t *testing.T) {
	t.Parallel()
	db := newDatabase(t)
	service := create.New(db.repo, db.tx, db.logger, db.observer)
	id := uuid.New()
	input := model.CreateInput{UserID: uuid.New(), DriverID: uuid.New(), Price: 500}
	start := make(chan struct{})
	type outcome struct {
		duplicate bool
		err       error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() {
			<-start
			duplicate, err := service.CreateCommand(t.Context(), id, input)
			results <- outcome{duplicate, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.duplicate == b.duplicate {
		t.Fatalf("concurrent delivery = %+v and %+v, want success and a duplicate", a, b)
	}
	if _, err := service.CreateCommand(t.Context(), uuid.New(), input); !errors.Is(err, trip.ErrDriverBusy) {
		t.Fatalf("new command with busy driver = %v, want ErrDriverBusy", err)
	}
	assertRowCounts(t, db.pool, 1, 1, 0)
	var count int
	if err := db.pool.QueryRow(t.Context(), "SELECT count(*) FROM processed_commands").Scan(&count); err != nil || count != 1 {
		t.Fatalf("inbox rows = %d, %v, want 1 after rollback", count, err)
	}
}

func TestKafkaCommandToDatabaseAndDLQ(t *testing.T) {
	t.Parallel()
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required for integration tests")
	}
	db := newDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	seeds := strings.Split(brokers, ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)

	suffix := uuid.NewString()
	commands, dead, group := "trip.commands.test."+suffix, "trip.commands.test."+suffix+".dlq", "trip-service-test-"+suffix
	admin := kadm.NewClient(client)
	createTestTopic(t, ctx, admin, commands, 3)
	createTestTopic(t, ctx, admin, dead, 1)
	service := create.New(db.repo, db.tx, db.logger, db.observer)

	tp := sdktrace.NewTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tp.RegisterSpanProcessor(recorder)
	tracer := tp.Tracer("integration")
	meter := noop.NewMeterProvider().Meter("integration")
	retries, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2,
	}, "integration", meter)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.NewProducer(seeds, 3*time.Second, time.Second, retries, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	handler, err := tripcommands.New(service, producer, dead, db.logger, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := kafka.NewConsumer(seeds, group, commands, 4, 3*time.Second, db.logger, handler.Handle)
	if err != nil {
		t.Fatal(err)
	}
	consumer.Start(ctx)
	t.Cleanup(func() {
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := consumer.Shutdown(stopCtx); err != nil {
			t.Errorf("shutdown command consumer: %v", err)
		}
	})

	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	key := []byte(driver.String())
	broken := &kgo.Record{Topic: commands, Key: key, Value: []byte("{malformed json")}
	body := fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,
		"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":30,"longitude":40},
		"price":1450,"issued_at":"2026-08-24T12:00:00Z"}`, id, user, driver)
	for _, record := range []*kgo.Record{
		broken,
		{Topic: commands, Key: key, Value: body},
		{Topic: commands, Key: key, Value: body},
	} {
		if err := producer.Publish(ctx, record); err != nil {
			t.Fatal(err)
		}
	}

	msg := receiveDeadLetter(t, ctx, seeds, dead)
	headers := kafka.Headers{Record: msg}
	if !bytes.Equal(msg.Key, key) || !bytes.Equal(msg.Value, broken.Value) ||
		headers.Get("dlq.original_topic") != commands || headers.Get("dlq.reason") != "invalid_json" {
		t.Fatalf("unexpected DLQ message: %v, %v, %v", string(msg.Key), string(msg.Value), msg.Headers)
	}

	waitUntilCaughtUp(t, ctx, admin, group, commands)
	var foundUser, foundDriver uuid.UUID
	var price int64
	if err := db.pool.QueryRow(ctx, `
		SELECT user_id, driver_id, price FROM trips
		JOIN processed_commands ON trips.id = processed_commands.trip_id WHERE command_id = $1`, id).
		Scan(&foundUser, &foundDriver, &price); err != nil {
		t.Fatalf("read trip from inbox: %v", err)
	}
	if foundUser != user || foundDriver != driver || price != 1450 {
		t.Fatalf("stored trip = %s/%s/%d", foundUser, foundDriver, price)
	}
	assertRowCounts(t, db.pool, 1, 1, 0)
	assertTracedCommands(t, recorder, commands)
}

func createTestTopic(t *testing.T, ctx context.Context, admin *kadm.Client, name string, partitions int32) {
	t.Helper()
	if _, err := admin.CreateTopic(ctx, partitions, 1, nil, name); err != nil {
		t.Fatalf("create isolated integration topic %s: %v", name, err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.DeleteTopic(cleanup, name); err != nil {
			t.Errorf("delete integration topic %s: %v", name, err)
		}
	})
}

func receiveDeadLetter(t *testing.T, ctx context.Context, seeds []string, topic string) *kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(seeds...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	fetches := client.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		t.Fatalf("read DLQ: %v", err)
	}
	records := fetches.Records()
	if len(records) != 1 {
		t.Fatalf("DLQ returned %d records, want 1", len(records))
	}
	return records[0]
}

func waitUntilCaughtUp(t *testing.T, ctx context.Context, admin *kadm.Client, group, topic string) {
	t.Helper()
	ticks := time.NewTicker(100 * time.Millisecond)
	defer ticks.Stop()
	for {
		lags, err := admin.Lag(ctx, group)
		entry := lags[group]
		lag, exists := entry.Lag.TotalByTopic()[topic]
		if err == nil && entry.Error() == nil && exists && lag.Lag == 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("consumer group %s did not catch up: %v, lag=%+v", group, ctx.Err(), lag)
		case <-ticks.C:
		}
	}
}

func assertTracedCommands(t *testing.T, recorder *tracetest.SpanRecorder, topic string) {
	t.Helper()
	publishes := make(map[trace.SpanID]trace.TraceID)
	for _, span := range recorder.Ended() {
		if span.Name() == "publish "+topic {
			publishes[span.SpanContext().SpanID()] = span.SpanContext().TraceID()
		}
	}
	var linked int
	for _, span := range recorder.Ended() {
		if span.Name() != "consume "+topic {
			continue
		}
		parent := span.Parent()
		// Kafka extraction marks the original span as remote.
		if !parent.IsRemote() || publishes[parent.SpanID()] != parent.TraceID() || parent.TraceID() != span.SpanContext().TraceID() {
			t.Fatalf("consume span lost its Kafka publish context: %v", parent)
		}
		linked++
	}
	if linked != 3 {
		t.Fatalf("linked %d command traces, want 3", linked)
	}
}
