package push

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Nse09940/template/internal/generated/push/v1"
	"github.com/Nse09940/template/internal/infra/retry"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestTokenBucketRefillsAtConfiguredRate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		bucket := newTokenBucket(10, 1)
		if !bucket.allow() || bucket.allow() {
			t.Fatal("expected one initial token")
		}
		for i := range 10 {
			time.Sleep(100 * time.Millisecond)
			if !bucket.allow() || bucket.allow() {
				t.Fatalf("refill %d did not issue exactly one token", i+1)
			}
		}
	})
}

func TestTokenBucketCapsConcurrentBurst(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		bucket := newTokenBucket(10, 4)
		time.Sleep(time.Hour)
		var allowed atomic.Int32
		var done sync.WaitGroup
		for range 100 {
			done.Go(func() {
				if bucket.allow() {
					allowed.Add(1)
				}
			})
		}
		done.Wait()
		if got := allowed.Load(); got != 4 {
			t.Fatalf("allowed %d simultaneous attempts, want 4", got)
		}
	})
}

func TestCircuitBreakerReopensOnFailedProbeAndRecovers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := testBreaker(t, 2, 2)
		failure := errors.New("service unavailable")
		fail := func() (breakerResult, error) { return failed, failure }
		ok := func() (breakerResult, error) { return succeeded, nil }
		expectBlocked := func() {
			t.Helper()
			err := b.run(t.Context(), func() (breakerResult, error) {
				t.Error("circuit allowed a call while open")
				return succeeded, nil
			})
			if !errors.Is(err, errCircuitOpen) {
				t.Fatalf("open circuit returned %v", err)
			}
		}
		for range 2 {
			if err := b.run(t.Context(), fail); !errors.Is(err, failure) {
				t.Fatal(err)
			}
		}
		expectBlocked()
		time.Sleep(time.Second)
		if err := b.run(t.Context(), ok); err != nil {
			t.Fatal(err)
		}
		if err := b.run(t.Context(), fail); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		expectBlocked()
		time.Sleep(time.Second)
		for range 2 {
			if err := b.run(t.Context(), ok); err != nil {
				t.Fatal(err)
			}
		}
		// In the closed state a single failure leaves the circuit available.
		if err := b.run(t.Context(), fail); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if err := b.run(t.Context(), ok); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCircuitBreakerLimitsConcurrentProbes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := testBreaker(t, 1, 1)
		failure := errors.New("service unavailable")
		if err := b.run(t.Context(), func() (breakerResult, error) { return failed, failure }); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		started, release, completed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			completed <- b.run(t.Context(), func() (breakerResult, error) {
				close(started)
				<-release
				return succeeded, nil
			})
		}()
		<-started
		err := b.run(t.Context(), func() (breakerResult, error) {
			t.Error("second concurrent probe entered")
			return succeeded, nil
		})
		close(release)
		if !errors.Is(err, errCircuitOpen) {
			t.Fatalf("second probe returned %v", err)
		}
		if err := <-completed; err != nil {
			t.Fatal(err)
		}
	})
}

func testBreaker(t *testing.T, failures, successes int) *circuitBreaker {
	t.Helper()
	counter, err := noop.NewMeterProvider().Meter("test").Int64Counter("test.transitions")
	if err != nil {
		t.Fatal(err)
	}
	return &circuitBreaker{
		state: breakerClosed, failureThreshold: failures, successThreshold: successes,
		openFor: time.Second, transitions: counter,
	}
}

type sendPushFunc func(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) (*pushv1.SendPushResponse, error)

func (fn sendPushFunc) SendPush(ctx context.Context, req *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
	return fn(ctx, req, opts...)
}

func TestRetriesReuseRequestIDAndConsumeTokensPerAttempt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		meter := noop.NewMeterProvider().Meter("test")
		retries, err := retry.New(retry.Config{
			MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2,
		}, "push", meter)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		stub := sendPushFunc(func(_ context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			ids = append(ids, req.GetRequestId())
			return nil, status.Error(codes.Unavailable, "temporary")
		})
		client, err := newClient(stub, Config{
			RequestTimeout: time.Second, AttemptTimeout: 250 * time.Millisecond, RateRPS: 1, RateBurst: 2,
			BreakerFailures: 5, BreakerOpen: time.Second, BreakerSuccesses: 1,
		}, retries, meter)
		if err != nil {
			t.Fatal(err)
		}
		err = client.RequestPosition(t.Context(), uuid.New(), uuid.New())
		if !errors.Is(err, errRateLimited) || len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] {
			t.Fatalf("sent %v, error %v, want two calls with one request ID and then a rate limit error", ids, err)
		}
	})
}

func TestPushRetriesOnlyTransientStatuses(t *testing.T) {
	t.Parallel()
	for code, want := range map[codes.Code]bool{
		codes.Unavailable: true, codes.DeadlineExceeded: true, codes.ResourceExhausted: true,
		codes.InvalidArgument: false, codes.PermissionDenied: false, codes.Canceled: false,
	} {
		if got := isRetryable(status.Error(code, "test")); got != want {
			t.Errorf("retry %s = %v, want %v", code, got, want)
		}
	}
}

func TestPushHonorsRetryAfterFromRateLimitedResponse(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		meter := noop.NewMeterProvider().Meter("test")
		retries, err := retry.New(retry.Config{
			MaxAttempts: 2, Initial: 100 * time.Millisecond, Max: 250 * time.Millisecond, Multiplier: 2,
		}, "push", meter)
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		stub := sendPushFunc(func(_ context.Context, _ *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			calls++
			if calls > 1 {
				return &pushv1.SendPushResponse{}, nil
			}
			for _, opt := range opts {
				if header, ok := opt.(grpc.HeaderCallOption); ok {
					*header.HeaderAddr = metadata.Pairs("retry-after", "1")
				}
			}
			return nil, status.Error(codes.ResourceExhausted, "retry later")
		})
		client, err := newClient(stub, Config{
			RequestTimeout: 2 * time.Second, AttemptTimeout: 250 * time.Millisecond, RateRPS: 10, RateBurst: 2,
			BreakerFailures: 5, BreakerOpen: time.Second, BreakerSuccesses: 1,
		}, retries, meter)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil || calls != 2 || time.Since(start) != time.Second {
			t.Fatalf("request took %s with %d attempts, error %v", time.Since(start), calls, err)
		}
	})
}
