package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Nse09940/template/internal/generated/push/v1"
	"github.com/Nse09940/template/internal/infra/retry"
)

var errRateLimited = errors.New("push service token bucket empty")

type Config struct {
	RequestTimeout   time.Duration
	AttemptTimeout   time.Duration
	RateRPS          float64
	RateBurst        int
	BreakerFailures  int
	BreakerOpen      time.Duration
	BreakerSuccesses int
}

type Client struct {
	conn      *grpc.ClientConn
	client    pushv1.PushServiceClient
	cfg       Config
	retries   *retry.Policy
	limiter   *tokenBucket
	breaker   *circuitBreaker
	decisions metric.Int64Counter
}

func New(addr string, cfg Config, retries *retry.Policy, meter metric.Meter, interceptor grpc.UnaryClientInterceptor) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithUnaryInterceptor(interceptor),
	)
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	client, err := newClient(pushv1.NewPushServiceClient(conn), cfg, retries, meter)
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	client.conn = conn
	return client, nil
}

func newClient(client pushv1.PushServiceClient, cfg Config, retries *retry.Policy, meter metric.Meter) (*Client, error) {
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions", metric.WithUnit("{request}"))
	if err != nil {
		return nil, fmt.Errorf("create rate limit counter: %w", err)
	}
	transitions, err := meter.Int64Counter("tripgo.circuitbreaker.transitions", metric.WithUnit("{transition}"))
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker counter: %w", err)
	}
	return &Client{
		client: client, cfg: cfg, retries: retries, decisions: decisions,
		limiter: newTokenBucket(cfg.RateRPS, cfg.RateBurst),
		breaker: &circuitBreaker{
			state: breakerClosed, failureThreshold: cfg.BreakerFailures, openFor: cfg.BreakerOpen,
			successThreshold: cfg.BreakerSuccesses, transitions: transitions,
		},
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	err := c.retries.Do(ctx, isRetryable, func(ctx context.Context) error {
		return c.breaker.run(ctx, func() (breakerResult, error) {
			return c.send(ctx, req)
		})
	})
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		err = status.FromContextError(err).Err()
	}
	if err != nil {
		return fmt.Errorf("request position from Push Service (%s): %w", status.Code(err), err)
	}
	return nil
}

func (c *Client) send(ctx context.Context, req *pushv1.SendPushRequest) (breakerResult, error) {
	if err := ctx.Err(); err != nil {
		return ignored, err
	}
	if !c.limiter.allow() {
		c.observeLimit(ctx, "throttled")
		return ignored, errRateLimited
	}
	c.observeLimit(ctx, "allowed")

	attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
	defer cancel()
	var headers, trailers metadata.MD
	_, err := c.client.SendPush(attemptCtx, req, grpc.Header(&headers), grpc.Trailer(&trailers))
	if err == nil {
		return succeeded, nil
	}
	if errors.Is(ctx.Err(), context.Canceled) || !isRetryable(err) {
		return ignored, err
	}
	if status.Code(err) == codes.ResourceExhausted {
		err = retryAfter(err, headers, trailers)
	}
	return failed, err
}

func (c *Client) observeLimit(ctx context.Context, result string) {
	c.decisions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", "push.request_position"), attribute.String("result", result),
	))
}

func retryAfter(err error, headers, trailers metadata.MD) error {
	for _, md := range []metadata.MD{headers, trailers} {
		if values := md.Get("retry-after"); len(values) > 0 {
			return retry.WithRetryAfter(err, values[0], time.Now())
		}
	}
	return err
}

func isRetryable(err error) bool {
	if errors.Is(err, errCircuitOpen) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

func (c *Client) Close() error { return c.conn.Close() }
