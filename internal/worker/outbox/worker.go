package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/model"
)

type store interface {
	Claim(ctx context.Context, now time.Time, limit int) ([]model.OutboxEvent, error)
	MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error
	Reschedule(ctx context.Context, id uuid.UUID, next time.Time, lastError string) error
	Pending(ctx context.Context) (count int64, oldest *time.Time, err error)
}

type publisher interface {
	Publish(ctx context.Context, event model.OutboxEvent) error
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type Config struct {
	PollInterval time.Duration
	BatchSize    int
}

type Worker struct {
	cfg         Config
	store       store
	tx          txManager
	publisher   publisher
	retries     *retry.Policy
	logger      *slog.Logger
	metrics     signals
	stopPolling context.CancelFunc
	abortWork   context.CancelFunc
	done        chan struct{}
}

func New(cfg Config, store store, tx txManager, publisher publisher, retries *retry.Policy,
	logger *slog.Logger, meter metric.Meter,
) (*Worker, error) {
	metrics, err := newSignals(meter)
	if err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg, store: store, tx: tx, publisher: publisher, retries: retries, logger: logger, metrics: metrics}, nil
}

func (w *Worker) Start(ctx context.Context) {
	pollCtx, stop := context.WithCancel(ctx)
	workCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	w.stopPolling, w.abortWork = stop, abort
	w.done = make(chan struct{})
	go w.run(pollCtx, workCtx)
}

func (w *Worker) Shutdown(ctx context.Context) error {
	if w.done == nil {
		return nil
	}
	w.stopPolling()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		w.abortWork()
		return ctx.Err()
	}
}

func (w *Worker) run(pollCtx, workCtx context.Context) {
	defer close(w.done)
	defer w.abortWork()
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for pollCtx.Err() == nil {
		w.poll(workCtx)
		select {
		case <-pollCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) poll(ctx context.Context) {
	count, oldest, err := w.store.Pending(ctx)
	if err != nil {
		w.logger.ErrorContext(ctx, "read outbox backlog failed", "error", err)
	} else {
		w.metrics.pending.Record(ctx, count)
		if oldest != nil {
			w.metrics.age.Record(ctx, max(0, time.Since(*oldest).Seconds()))
		}
		if count == 0 {
			return
		}
	}
	if err := w.publishBatch(ctx); err != nil {
		w.logger.ErrorContext(ctx, "process outbox batch failed", "error", err)
	}
}

func (w *Worker) publishBatch(ctx context.Context) error {
	var sent, failed int64
	err := w.tx.Do(ctx, func(ctx context.Context) error {
		batch, err := w.store.Claim(ctx, time.Now(), w.cfg.BatchSize)
		if err != nil {
			return err
		}
		for _, event := range batch {
			ok, err := w.deliver(ctx, event)
			if err != nil {
				return err
			}
			if ok {
				sent++
			} else {
				failed++
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if sent > 0 {
		w.metrics.published.Add(ctx, sent, metric.WithAttributes(attribute.String("result", "ok")))
	}
	if failed > 0 {
		w.metrics.published.Add(ctx, failed, metric.WithAttributes(attribute.String("result", "error")))
	}
	return nil
}

func (w *Worker) deliver(ctx context.Context, event model.OutboxEvent) (bool, error) {
	err := w.publisher.Publish(ctx, event)
	at := time.Now()
	if err != nil {
		next := at.Add(w.retries.Delay(event.Attempts))
		return false, w.store.Reschedule(ctx, event.ID, next, err.Error())
	}
	return true, w.store.MarkPublished(ctx, event.ID, at)
}
