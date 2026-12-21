//go:build integration

package trip_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/finish"
	"github.com/Nse09940/template/internal/usecase/trip/get"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
	"github.com/Nse09940/template/internal/worker/outbox"
)

func TestFinishRollsBackTripAndHistoryWhenOutboxInsertFails(t *testing.T) {
	t.Parallel()
	db := newDatabase(t)
	ctx := t.Context()
	value := activeTrip()
	if err := db.tx.Do(ctx, func(ctx context.Context) error { return insertTripAndHistory(ctx, db, value) }); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(ctx, "ALTER TABLE outbox_events ADD CONSTRAINT fixture_outbox_failure CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	hub := positionstream.New(get.New(db.repo), 4)
	service := finish.New(db.repo, db.tx, db.logger, db.observer, db.events, hub)
	_, err := service.Finish(ctx, value.ID)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "fixture_outbox_failure" {
		t.Fatalf("finish error = %v, want the outbox insert failure", err)
	}
	stored, err := db.repo.GetByID(ctx, value.ID)
	if err != nil || stored.Status != trip.StatusActive || stored.FinishedAt != nil {
		t.Fatalf("trip after rollback = %+v, %v", stored, err)
	}
	assertRowCounts(t, db.pool, 1, 1, 0)
	count, _, err := db.outbox.Pending(ctx)
	if err != nil || count != 0 || db.observer.completed.Load() != 0 {
		t.Fatalf("after rollback, pending = %d, completed = %d, error = %v", count, db.observer.completed.Load(), err)
	}
}

func TestOutboxReplicasSkipLocksAndPreserveTripOrder(t *testing.T) {
	t.Parallel()
	db := newDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	created := time.Now().Add(-time.Hour)
	tripID := uuid.New()
	first, next, other := uuid.New(), uuid.New(), uuid.New()
	events := []model.OutboxEvent{
		{ID: first, AggregateID: tripID, CreatedAt: created},
		{ID: next, AggregateID: tripID, CreatedAt: created.Add(time.Minute)},
		{ID: other, AggregateID: uuid.New(), CreatedAt: created.Add(2 * time.Minute)},
	}
	err := db.tx.Do(ctx, func(ctx context.Context) error {
		for _, event := range events {
			event.AggregateType, event.EventType, event.Payload = "trip", "trip.completed", []byte("{}")
			if err := db.outbox.Enqueue(ctx, event); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	published := make(chan uuid.UUID, 8)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	broker := outboxPublishFunc(func(ctx context.Context, event model.OutboxEvent) error {
		select {
		case published <- event.ID:
		case <-ctx.Done():
			return ctx.Err()
		}
		if event.ID == first {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		}
		return nil
	})
	firstReplica := startOutboxReplica(t, ctx, db, broker)
	expectOutboxPublish(t, ctx, published, first)
	secondReplica := startOutboxReplica(t, ctx, db, broker)
	expectOutboxPublish(t, ctx, published, other)
	unblock()
	expectOutboxPublish(t, ctx, published, next)
	if err := errors.Join(firstReplica.Shutdown(ctx), secondReplica.Shutdown(ctx)); err != nil {
		t.Fatal(err)
	}
	count, _, err := db.outbox.Pending(ctx)
	if count != 0 || err != nil || len(published) != 0 {
		t.Fatalf("after draining both replicas, pending = %d, error = %v, duplicate sends = %d", count, err, len(published))
	}
}

type outboxPublishFunc func(context.Context, model.OutboxEvent) error

func (fn outboxPublishFunc) Publish(ctx context.Context, event model.OutboxEvent) error {
	return fn(ctx, event)
}

func startOutboxReplica(t *testing.T, ctx context.Context, db database, publisher outboxPublishFunc) *outbox.Worker {
	t.Helper()
	meter := noop.NewMeterProvider().Meter("integration")
	backoff, err := retry.New(retry.Config{
		MaxAttempts: 1, Initial: time.Second, Max: time.Second, Multiplier: 1,
	}, "test", meter)
	if err != nil {
		t.Fatal(err)
	}
	replica, err := outbox.New(outbox.Config{PollInterval: 10 * time.Millisecond, BatchSize: 1},
		db.outbox, db.tx, publisher, backoff, db.logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	replica.Start(ctx)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := replica.Shutdown(ctx); err != nil {
			t.Errorf("shutdown outbox replica: %v", err)
		}
	})
	return replica
}

func expectOutboxPublish(t *testing.T, ctx context.Context, events <-chan uuid.UUID, expected uuid.UUID) {
	t.Helper()
	select {
	case got := <-events:
		if got != expected {
			t.Fatalf("received event %s, want %s", got, expected)
		}
	case <-ctx.Done():
		t.Fatalf("publisher did not send %s: %v", expected, ctx.Err())
	}
}
