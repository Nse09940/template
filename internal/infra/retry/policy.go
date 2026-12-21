package retry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type Policy struct {
	cfg       Config
	operation attribute.KeyValue
	attempts  metric.Int64Counter
}

func New(cfg Config, operation string, meter metric.Meter) (*Policy, error) {
	if cfg.MaxAttempts <= 0 || cfg.Initial <= 0 || cfg.Max < cfg.Initial ||
		math.IsNaN(cfg.Multiplier) || math.IsInf(cfg.Multiplier, 0) || cfg.Multiplier < 1 ||
		math.IsNaN(cfg.Jitter) || cfg.Jitter < 0 || cfg.Jitter > 1 {
		return nil, fmt.Errorf("invalid retry configuration for %s", operation)
	}
	attempts, err := meter.Int64Counter("tripgo.retry.attempts", metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, fmt.Errorf("create retry counter: %w", err)
	}
	return &Policy{cfg: cfg, operation: attribute.String("operation", operation), attempts: attempts}, nil
}

// Delay is also used to persist the next attempt of a failed outbox delivery.
// The first retry uses index zero.
func (p *Policy) Delay(index int) time.Duration {
	ceiling := float64(p.cfg.Max)
	delay := min(ceiling, float64(p.cfg.Initial)*math.Pow(p.cfg.Multiplier, float64(index)))
	if p.cfg.Jitter > 0 {
		delay *= 1 + (2*rand.Float64()-1)*p.cfg.Jitter //nolint:gosec // Jitter distributes retry timing.
	}
	if delay >= ceiling {
		return p.cfg.Max
	}
	return time.Duration(delay)
}

// Do spends only the time available in ctx, including the backoff between calls.
func (p *Policy) Do(ctx context.Context, retryable func(error) bool, call func(context.Context) error) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			p.record(ctx, "retry")
		}
		err := call(ctx)
		if err == nil {
			p.record(ctx, "success")
			return nil
		}
		if !retryable(err) {
			return err
		}
		if attempt+1 == p.cfg.MaxAttempts {
			p.record(ctx, "exhausted")
			return err
		}
		if err := wait(ctx, p.nextDelay(attempt, err)); err != nil {
			p.record(ctx, "exhausted")
			return err
		}
	}
}

func (p *Policy) nextDelay(attempt int, err error) time.Duration {
	var after *afterError
	if errors.As(err, &after) {
		return after.delay
	}
	return p.Delay(attempt)
}

func (p *Policy) record(ctx context.Context, outcome string) {
	p.attempts.Add(ctx, 1, metric.WithAttributes(p.operation, attribute.String("outcome", outcome)))
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type afterError struct {
	error
	delay time.Duration
}

func (e *afterError) Unwrap() error { return e.error }

// WithRetryAfter attaches a server-provided retry delay when the value is valid.
func WithRetryAfter(err error, value string, now time.Time) error {
	value = strings.TrimSpace(value)
	seconds, parseErr := strconv.ParseUint(value, 10, 64)
	if parseErr == nil && seconds <= uint64(math.MaxInt64/int64(time.Second)) {
		return &afterError{error: err, delay: time.Duration(seconds) * time.Second}
	}
	if at, parseErr := http.ParseTime(value); parseErr == nil {
		return &afterError{error: err, delay: max(0, at.Sub(now))}
	}
	return err
}
