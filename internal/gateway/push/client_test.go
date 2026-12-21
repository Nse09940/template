package push

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pushv1 "github.com/Nse09940/template/internal/generated/push/v1"
	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/infra/telemetry"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	requests chan *pushv1.SendPushRequest
	code     codes.Code
	wait     bool
}

func (s *pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	if s.wait {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	s.requests <- req
	if s.code == codes.OK {
		return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
	}
	return nil, status.Error(s.code, "push stub response")
}

func TestRequestPosition(t *testing.T) {
	t.Parallel()
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			s := &pushServer{code: code, requests: make(chan *pushv1.SendPushRequest, 2)}
			client := newPushTestClient(t, s, time.Second)
			tripID, driverID := uuid.New(), uuid.New()
			ids := make(map[string]bool)
			for range 2 {
				if err := client.RequestPosition(t.Context(), tripID, driverID); status.Code(err) != code {
					t.Fatalf("request position returned %v, want %s", err, code)
				}
				req := <-s.requests
				id, err := uuid.Parse(req.GetRequestId())
				if err != nil || id == uuid.Nil || ids[req.GetRequestId()] || req.GetRecipientId() != driverID.String() ||
					req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.GetData()["trip_id"] != tripID.String() {
					t.Fatalf("unexpected push: %v", req)
				}
				ids[req.GetRequestId()] = true
			}
		})
	}
}

func TestRequestPositionHasDeadline(t *testing.T) {
	t.Parallel()
	client := newPushTestClient(t, &pushServer{wait: true}, 100*time.Millisecond)
	err := client.RequestPosition(t.Context(), uuid.New(), uuid.New())
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("request position returned %v, want DeadlineExceeded", err)
	}
}

func newPushTestClient(t *testing.T, stub *pushServer, timeout time.Duration) *Client {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, stub)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil {
			t.Errorf("serve Push Service stub: %v", err)
		}
	}()
	t.Cleanup(func() {
		server.Stop()
		<-done
	})
	interceptor, err := telemetry.RPCClientInterceptor(tracenoop.NewTracerProvider().Tracer("test"), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///push", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(interceptor),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close push client: %v", err)
		}
	})
	meter := noop.NewMeterProvider().Meter("test")
	retries, err := retry.New(retry.Config{
		MaxAttempts: 1, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 1,
	}, "test", meter)
	if err != nil {
		t.Fatal(err)
	}
	client, err := newClient(pushv1.NewPushServiceClient(conn), Config{
		RequestTimeout: timeout, AttemptTimeout: timeout, RateRPS: 10, RateBurst: 4,
		BreakerFailures: 5, BreakerOpen: time.Second, BreakerSuccesses: 1,
	}, retries, meter)
	if err != nil {
		t.Fatal(err)
	}
	return client
}
