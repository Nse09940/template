package outbox

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestOutboxRetriesAfterBrokerRecovers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		meter := noop.NewMeterProvider().Meter("test")
		policy, err := retry.New(retry.Config{
			MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2,
		}, "test", meter)
		if err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		disk := &pendingEvent{event: model.OutboxEvent{ID: id}}
		broker := &brokerStub{t: t, wantID: id, err: errors.New("broker unavailable")}
		w, err := New(Config{PollInterval: time.Second, BatchSize: 1}, disk, inlineTransaction{}, broker,
			policy, slog.New(slog.DiscardHandler), meter)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		runBatch := func() {
			t.Helper()
			if err := w.publishBatch(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		runBatch()
		if disk.published || disk.event.Attempts != 1 || disk.lastError != broker.err.Error() ||
			!disk.next.Equal(start.Add(100*time.Millisecond)) {
			t.Fatalf("failed delivery was not rescheduled: %+v", disk)
		}
		broker.err = nil
		runBatch()
		if broker.calls != 1 {
			t.Fatalf("published before the backoff expired: %d calls", broker.calls)
		}
		time.Sleep(100 * time.Millisecond)
		runBatch()
		runBatch()
		if !disk.published || disk.event.Attempts != 1 || broker.calls != 2 {
			t.Fatalf("recovered delivery = %+v, %d calls", disk, broker.calls)
		}
	})
}

type pendingEvent struct {
	event     model.OutboxEvent
	next      time.Time
	lastError string
	published bool
}

func (p *pendingEvent) Claim(_ context.Context, now time.Time, _ int) ([]model.OutboxEvent, error) {
	if p.published || p.next.After(now) {
		return nil, nil
	}
	return []model.OutboxEvent{p.event}, nil
}

func (p *pendingEvent) MarkPublished(context.Context, uuid.UUID, time.Time) error {
	p.published = true
	return nil
}

func (p *pendingEvent) Reschedule(_ context.Context, _ uuid.UUID, at time.Time, cause string) error {
	p.event.Attempts++
	p.next, p.lastError = at, cause
	return nil
}

func (p *pendingEvent) Pending(context.Context) (int64, *time.Time, error) {
	if p.published {
		return 0, nil, nil
	}
	return 1, &p.event.CreatedAt, nil
}

type inlineTransaction struct{}

func (inlineTransaction) Do(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type brokerStub struct {
	t      *testing.T
	wantID uuid.UUID
	err    error
	calls  int
}

func (b *brokerStub) Publish(_ context.Context, event model.OutboxEvent) error {
	b.t.Helper()
	if event.ID != b.wantID {
		b.t.Errorf("publish ID = %s, want %s", event.ID, b.wantID)
	}
	b.calls++
	return b.err
}
