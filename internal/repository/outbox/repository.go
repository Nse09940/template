package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nse09940/template/internal/infra/postgres/transaction"
	"github.com/Nse09940/template/internal/model"
)

var errTransactionRequired = errors.New("outbox operation requires a transaction")

type Repository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Repository {
	return &Repository{pool: pool, timeout: timeout}
}

func (r *Repository) Enqueue(ctx context.Context, event model.OutboxEvent) error {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return errTransactionRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := tx.Exec(ctx, `
		INSERT INTO outbox_events
			(id, aggregate_type, aggregate_id, event_type, payload, created_at, next_attempt_at, traceparent, tracestate)
		VALUES ($1, $2, $3, $4, $5, $6, $6, $7, $8)`,
		event.ID, event.AggregateType, event.AggregateID, event.EventType,
		event.Payload, event.CreatedAt, event.Traceparent, event.Tracestate,
	)
	if err != nil {
		return fmt.Errorf("enqueue outbox event: %w", err)
	}
	return nil
}

// Claim locks at most one event per aggregate. An older event waiting for its
// next attempt still blocks newer events of the same aggregate.
func (r *Repository) Claim(ctx context.Context, now time.Time, limit int) ([]model.OutboxEvent, error) {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return nil, errTransactionRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := tx.Query(ctx, `
		SELECT e.id, e.aggregate_type, e.aggregate_id, e.event_type, e.payload, e.created_at, e.attempts,
		       e.traceparent, e.tracestate
		FROM outbox_events AS e
		WHERE e.published_at IS NULL AND e.next_attempt_at <= $1
		  AND NOT EXISTS (
		      SELECT 1 FROM outbox_events AS older
		      WHERE older.aggregate_type = e.aggregate_type AND older.aggregate_id = e.aggregate_id
		        AND older.published_at IS NULL AND (older.created_at, older.id) < (e.created_at, e.id)
		  )
		ORDER BY e.next_attempt_at, e.created_at, e.id
		LIMIT $2
		FOR UPDATE OF e SKIP LOCKED`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", err)
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return nil, fmt.Errorf("read claimed outbox events: %w", err)
	}
	return events, nil
}

func scanEvent(row pgx.CollectableRow) (model.OutboxEvent, error) {
	var event model.OutboxEvent
	err := row.Scan(&event.ID, &event.AggregateType, &event.AggregateID, &event.EventType,
		&event.Payload, &event.CreatedAt, &event.Attempts, &event.Traceparent, &event.Tracestate)
	return event, err
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return errTransactionRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := tx.Exec(ctx, "UPDATE outbox_events SET published_at = $2 WHERE id = $1", id, at)
	if err != nil {
		return fmt.Errorf("mark outbox event published: %w", err)
	}
	return nil
}

func (r *Repository) Reschedule(ctx context.Context, id uuid.UUID, next time.Time, lastError string) error {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return errTransactionRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := tx.Exec(ctx, `
		UPDATE outbox_events SET attempts = attempts + 1, next_attempt_at = $2, last_error = $3
		WHERE id = $1`, id, next, lastError)
	if err != nil {
		return fmt.Errorf("reschedule outbox event: %w", err)
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, *time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	var oldest *time.Time
	err := r.pool.QueryRow(ctx, "SELECT count(*), min(created_at) FROM outbox_events WHERE published_at IS NULL").
		Scan(&count, &oldest)
	if err != nil {
		return 0, nil, fmt.Errorf("read outbox backlog: %w", err)
	}
	return count, oldest, nil
}
