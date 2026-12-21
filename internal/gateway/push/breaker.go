package push

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var errCircuitOpen = errors.New("push service circuit breaker open")

type breakerState string

const (
	breakerClosed   breakerState = "closed"
	breakerOpen     breakerState = "open"
	breakerHalfOpen breakerState = "half-open"
)

type breakerResult uint8

const (
	ignored breakerResult = iota
	succeeded
	failed
)

type circuitBreaker struct {
	mu               sync.Mutex
	failureThreshold int
	successThreshold int
	openFor          time.Duration
	transitions      metric.Int64Counter

	state      breakerState
	generation uint64
	openUntil  time.Time
	failures   int
	successes  int
	probes     int
}

func (b *circuitBreaker) run(ctx context.Context, call func() (breakerResult, error)) error {
	generation, allowed := b.acquire(ctx)
	if !allowed {
		return errCircuitOpen
	}
	result, err := call()
	if b.complete(ctx, generation, result) && err != nil {
		return fmt.Errorf("%w: %w", errCircuitOpen, err)
	}
	return err
}

func (b *circuitBreaker) acquire(ctx context.Context) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == breakerOpen {
		if time.Now().Before(b.openUntil) {
			return 0, false
		}
		b.transition(ctx, breakerHalfOpen)
	}
	if b.state == breakerHalfOpen {
		if b.probes+b.successes >= b.successThreshold {
			return 0, false
		}
		b.probes++
	}
	return b.generation, true
}

func (b *circuitBreaker) complete(ctx context.Context, generation uint64, result breakerResult) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	// A late result belongs to the previous state if the breaker has moved on.
	if generation != b.generation {
		return b.state == breakerOpen
	}
	if b.state == breakerHalfOpen {
		b.completeProbe(ctx, result)
		return b.state == breakerOpen
	}
	switch result {
	case succeeded:
		b.failures = 0
	case failed:
		b.failures++
		if b.failures >= b.failureThreshold {
			b.transition(ctx, breakerOpen)
		}
	}
	return b.state == breakerOpen
}

func (b *circuitBreaker) completeProbe(ctx context.Context, result breakerResult) {
	b.probes--
	switch result {
	case failed:
		b.transition(ctx, breakerOpen)
	case succeeded:
		b.successes++
		if b.successes == b.successThreshold {
			b.transition(ctx, breakerClosed)
		}
	}
}

func (b *circuitBreaker) transition(ctx context.Context, state breakerState) {
	b.state = state
	b.generation++
	b.failures, b.successes, b.probes = 0, 0, 0
	if state == breakerOpen {
		b.openUntil = time.Now().Add(b.openFor)
	}
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("state", string(state))))
}
