package watchtest_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Nse09940/template/internal/domain/trip"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	rpctrip "github.com/Nse09940/template/internal/grpc/trip"
	"github.com/Nse09940/template/internal/grpc/trip/watchpositions"
	"github.com/Nse09940/template/internal/infra/telemetry"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestWatchTripPositionsBroadcastsAndClosesOnFinish(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	setup := newWatchTest(t, id, 2)
	parent := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	first := openWatch(t, metadata.AppendToOutgoingContext(setup.ctx, "traceparent", parent), setup.client, id)
	second := openWatch(t, setup.ctx, setup.client, id)
	position := model.Position{ID: 1, TripID: id, Coordinates: model.Coordinates{Latitude: 56, Longitude: 40}, RecordedAt: time.Unix(12345, 0).UTC()}
	publish(t, setup.hub, position)

	// A point already queued at finish must be delivered before the normal EOF.
	finishTrip(t, setup.hub, id)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		expectPosition(t, stream, position)
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("finished stream returned %v, want EOF", err)
		}
	}
	setup.gracefulStop(t)
	assertStreamTrace(t, setup.spans, parent)
}

func TestWatchTripPositionsEvictsBlockedSender(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	// The decorator blocks the first point sent on one RPC until the actual
	// gRPC transport cancels it. This models receiver backpressure without sleeps.
	blocked := make(chan struct{})
	unblocked := make(chan struct{})
	slow := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		md, _ := metadata.FromIncomingContext(stream.Context())
		if len(md.Get("test-slow")) == 0 {
			return next(srv, stream)
		}
		return next(srv, blockingStream{ServerStream: stream, entered: blocked, exited: unblocked})
	})
	setup := newWatchTest(t, id, 1, slow)
	fast := openWatch(t, setup.ctx, setup.client, id)
	stalled := openWatch(t, metadata.AppendToOutgoingContext(setup.ctx, "test-slow", "yes"), setup.client, id)
	for i := int64(1); i <= 3; i++ {
		position := model.Position{ID: i, TripID: id, RecordedAt: time.Unix(i, 0).UTC()}
		publish(t, setup.hub, position)
		expectPosition(t, fast, position)
		if i == 1 {
			awaitSignal(t, setup.ctx, blocked, "first send never blocked")
		}
	}
	if _, err := stalled.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("slow stream returned %v, want ResourceExhausted", err)
	}
	awaitSignal(t, setup.ctx, unblocked, "stalled sender did not exit after the RPC returned")
	last := model.Position{ID: 4, TripID: id, RecordedAt: time.Unix(4, 0).UTC()}
	publish(t, setup.hub, last)
	expectPosition(t, fast, last)
}

func TestWatchTripPositionsClientCancellationAndShutdown(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	ended := make(chan error, 2)
	recordExit := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		err := next(srv, stream)
		ended <- err
		return err
	})
	setup := newWatchTest(t, id, 1, recordExit)
	ctx, cancel := context.WithCancel(setup.ctx)
	defer cancel()
	clientCancelled := openWatch(t, ctx, setup.client, id)
	waiting := openWatch(t, setup.ctx, setup.client, id)
	cancel()
	if _, err := clientCancelled.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("client cancellation returned %v, want Canceled", err)
	}
	select {
	case err := <-ended:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("cancelled server handler returned %v", err)
		}
	case <-setup.ctx.Done():
		t.Fatal("cancelled server handler did not exit")
	}
	setup.hub.Shutdown()
	if _, err := waiting.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("shutdown returned %v, want Unavailable", err)
	}
	setup.gracefulStop(t)
}

func TestWatchTripPositionsRejectsTripsThatCannotBeWatched(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	logger := slog.New(slog.DiscardHandler)
	trips := NewMocktripLookup(gomock.NewController(t))
	hub := positionstream.New(trips, 1)
	handler := watchpositions.New(hub, time.Second, logger)
	setup := startWatchServer(t, hub, handler)
	for _, test := range []struct {
		name      string
		id        string
		status    trip.Status
		lookupErr error
		code      codes.Code
	}{
		{name: "invalid UUID", id: "invalid", code: codes.InvalidArgument},
		{name: "missing", id: id.String(), lookupErr: trip.ErrTripNotFound, code: codes.NotFound},
		{name: "completed", id: id.String(), status: trip.StatusCompleted, code: codes.FailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.code != codes.InvalidArgument {
				trips.EXPECT().Get(gomock.Any(), id).Return(model.Trip{ID: id, Status: test.status}, test.lookupErr)
			}
			stream, err := setup.client.WatchTripPositions(setup.ctx, &tripv1.WatchTripPositionsRequest{TripId: test.id})
			if err == nil {
				_, err = stream.Recv()
			}
			if status.Code(err) != test.code {
				t.Fatalf("watch returned %v, want %s", err, test.code)
			}
		})
	}
}

//go:generate go run go.uber.org/mock/mockgen -source=watch_test.go -destination=mocks_test.go -package=watchtest_test
type tripLookup interface {
	Get(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

var _ tripLookup = (*MocktripLookup)(nil)

type blockingStream struct {
	grpc.ServerStream
	entered chan struct{}
	exited  chan struct{}
}

func (s blockingStream) SendMsg(any) error {
	close(s.entered)
	defer close(s.exited)
	<-s.Context().Done()
	return status.FromContextError(s.Context().Err()).Err()
}

type watchTest struct {
	ctx    context.Context
	server *grpc.Server
	client tripv1.TripServiceClient
	hub    *positionstream.Hub
	spans  *tracetest.SpanRecorder
}

func newWatchTest(t *testing.T, id uuid.UUID, buffer int, options ...grpc.ServerOption) watchTest {
	t.Helper()
	trips := NewMocktripLookup(gomock.NewController(t))
	trips.EXPECT().Get(gomock.Any(), id).Return(model.Trip{ID: id, Status: trip.StatusActive}, nil).AnyTimes()
	hub := positionstream.New(trips, buffer)
	handler := watchpositions.New(hub, time.Second, slog.New(slog.DiscardHandler))
	return startWatchServer(t, hub, handler, options...)
}

func startWatchServer(t *testing.T, hub *positionstream.Hub, handler *watchpositions.Handler, extra ...grpc.ServerOption) watchTest {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	listener := bufconn.Listen(1 << 20)
	logger := slog.New(slog.DiscardHandler)
	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("watch-test")
	options, err := telemetry.RPCServerOptions(tracer, noop.NewMeterProvider().Meter("test"), logger)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(append(options, extra...)...)
	tripv1.RegisterTripServiceServer(server, rpctrip.New(logger, nil, nil, nil, nil, nil, handler))
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve test gRPC: %v", err)
		}
	}()
	t.Cleanup(func() {
		hub.Shutdown()
		server.Stop()
		<-done
	})
	conn, err := grpc.NewClient("passthrough:///trip",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return watchTest{ctx: ctx, server: server, client: tripv1.NewTripServiceClient(conn), hub: hub, spans: spans}
}

func (s watchTest) gracefulStop(t *testing.T) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(stopped)
	}()
	awaitSignal(t, s.ctx, stopped, "gRPC did not stop gracefully")
}

func openWatch(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, id uuid.UUID) tripv1.TripService_WatchTripPositionsClient {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatalf("subscribe to trip %s: %v", id, err)
	}
	return stream
}

func expectPosition(t *testing.T, stream tripv1.TripService_WatchTripPositionsClient, want model.Position) {
	t.Helper()
	got, err := stream.Recv()
	if err != nil {
		t.Fatalf("receive position: %v", err)
	}
	if got.GetId() != want.ID || got.GetTripId() != want.TripID.String() || !got.GetRecordedAt().AsTime().Equal(want.RecordedAt) ||
		got.GetCoordinates().GetLatitude() != want.Coordinates.Latitude || got.GetCoordinates().GetLongitude() != want.Coordinates.Longitude {
		t.Fatalf("got %v, want %+v", got, want)
	}
}

func publish(t *testing.T, hub *positionstream.Hub, point model.Position) {
	t.Helper()
	release, err := hub.Lock(t.Context(), point.TripID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	hub.Publish(point)
}

func finishTrip(t *testing.T, hub *positionstream.Hub, id uuid.UUID) {
	t.Helper()
	release, err := hub.Lock(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	hub.Finish(id)
}

func awaitSignal(t *testing.T, ctx context.Context, done <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(failure)
	}
}

func assertStreamTrace(t *testing.T, recorder *tracetest.SpanRecorder, parent string) {
	t.Helper()
	const method = "tripgo.trip.v1.TripService/WatchTripPositions"
	for _, span := range recorder.Ended() {
		if span.Name() == method && span.SpanKind() == trace.SpanKindServer && span.Parent().IsRemote() &&
			span.SpanContext().TraceID().String() == parent[3:35] && span.Parent().SpanID().String() == parent[36:52] {
			return
		}
	}
	t.Fatal("WatchTripPositions span did not continue the incoming W3C trace")
}
