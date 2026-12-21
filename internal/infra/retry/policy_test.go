package retry

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
)

func testPolicy(t *testing.T, jitter float64) *Policy {
	t.Helper()
	policy, err := New(Config{
		MaxAttempts: 4, Initial: 100 * time.Millisecond, Max: 250 * time.Millisecond,
		Multiplier: 2, Jitter: jitter,
	}, "test", noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func TestBackoffCapsDelayAndBoundsJitter(t *testing.T) {
	t.Parallel()
	policy := testPolicy(t, 0)
	for index, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 250 * time.Millisecond, 250 * time.Millisecond} {
		if got := policy.Delay(index); got != want {
			t.Fatalf("delay %d = %s, want %s", index, got, want)
		}
	}
	jittered := testPolicy(t, 0.2)
	for range 200 {
		if got := jittered.Delay(1); got < 160*time.Millisecond || got > 240*time.Millisecond {
			t.Fatalf("jittered second delay outside ±20%%: %s", got)
		}
		if got := jittered.Delay(3); got < 200*time.Millisecond || got > 250*time.Millisecond {
			t.Fatalf("jittered delay outside the capped range: %s", got)
		}
	}
}

func TestRetriesOnlyTemporaryErrorsUpToAttemptLimit(t *testing.T) {
	t.Parallel()
	temporary := errors.New("temporary")
	permanent := errors.New("permanent")
	for _, tt := range []struct {
		name        string
		failure     error
		resolveAt   int
		wantErr     error
		wantOffsets []time.Duration
	}{
		{name: "eventual success", failure: temporary, resolveAt: 3, wantOffsets: []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond}},
		{name: "exhausted", failure: temporary, wantErr: temporary, wantOffsets: []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond, 550 * time.Millisecond}},
		{name: "permanent", failure: permanent, wantErr: permanent, wantOffsets: []time.Duration{0}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var offsets []time.Duration
				err := testPolicy(t, 0).Do(t.Context(), func(err error) bool { return errors.Is(err, temporary) }, func(context.Context) error {
					offsets = append(offsets, time.Since(start))
					if len(offsets) == tt.resolveAt {
						return nil
					}
					return tt.failure
				})
				if !errors.Is(err, tt.wantErr) || !slices.Equal(offsets, tt.wantOffsets) {
					t.Fatalf("calls at %v, error %v, want %v and %v", offsets, err, tt.wantOffsets, tt.wantErr)
				}
			})
		})
	}
}

func TestRetryAfterOverridesBackoff(t *testing.T) {
	t.Parallel()
	temporary := errors.New("retry later")
	for _, tt := range []struct {
		name string
		when func(time.Time) string
	}{
		{name: "seconds", when: func(time.Time) string { return "2" }},
		{name: "HTTP date", when: func(now time.Time) string { return now.Add(2 * time.Second).UTC().Format(http.TimeFormat) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				calls := 0
				err := testPolicy(t, 0).Do(t.Context(), func(err error) bool { return errors.Is(err, temporary) }, func(context.Context) error {
					calls++
					if calls == 1 {
						return WithRetryAfter(temporary, tt.when(start), start)
					}
					return nil
				})
				if err != nil || calls != 2 || time.Since(start) != 2*time.Second {
					t.Fatalf("retry after %s with %d calls: %v", time.Since(start), calls, err)
				}
			})
		})
	}
}

func TestRetryStopsWaitingWhenContextEnds(t *testing.T) {
	t.Parallel()
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(want.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const budget = 50 * time.Millisecond
				start := time.Now()
				var ctx context.Context
				var cancel context.CancelFunc
				if errors.Is(want, context.Canceled) {
					ctx, cancel = context.WithCancel(t.Context())
					defer time.AfterFunc(budget, cancel).Stop()
				} else {
					ctx, cancel = context.WithTimeout(t.Context(), budget)
				}
				defer cancel()
				calls := 0
				err := testPolicy(t, 0).Do(ctx, func(error) bool { return true }, func(context.Context) error {
					calls++
					return WithRetryAfter(errors.New("try later"), "2", start)
				})
				if !errors.Is(err, want) || calls != 1 || time.Since(start) != budget {
					t.Fatalf("stopped after %s with %d calls: %v, want %v", time.Since(start), calls, err, want)
				}
			})
		})
	}
}
