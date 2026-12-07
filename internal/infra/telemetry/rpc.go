package telemetry

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func RPCServerInterceptors(tracer trace.Tracer, meter metric.Meter, logger *slog.Logger) ([]grpc.UnaryServerInterceptor, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return []grpc.UnaryServerInterceptor{
		traceRPC(tracer), measureRPC(duration), logRPC(logger), recoverRPC(logger),
	}, nil
}

func traceRPC(tracer trace.Tracer) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		ctx = propagation.TraceContext{}.Extract(ctx, metadataCarrier(md))
		ctx, span := tracer.Start(ctx, strings.TrimPrefix(info.FullMethod, "/"), trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		reply, err := next(ctx, req)
		recordRPCStatus(span, err)
		return reply, err
	}
}

func measureRPC(duration metric.Float64Histogram) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		started := time.Now()
		reply, err := next(ctx, req)
		recordRPCDuration(ctx, duration, started, info.FullMethod, err)
		return reply, err
	}
}

func logRPC(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		reply, err := next(ctx, req)
		logger.DebugContext(ctx, "gRPC request completed", "method", info.FullMethod, "grpc_code", status.Code(err).String())
		return reply, err
	}
}

func recoverRPC(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (reply any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC handler panic", "panic", recovered, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "an internal error occurred")
			}
		}()
		return next(ctx, req)
	}
}

func RPCClientInterceptor(tracer trace.Tracer, meter metric.Meter) (grpc.UnaryClientInterceptor, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := tracer.Start(ctx, strings.TrimPrefix(method, "/"), trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		md, ok := metadata.FromOutgoingContext(ctx)
		if !ok {
			md = metadata.MD{}
		}
		propagation.TraceContext{}.Inject(ctx, metadataCarrier(md))
		ctx = metadata.NewOutgoingContext(ctx, md)
		started := time.Now()
		err := invoke(ctx, method, req, reply, conn, opts...)
		recordRPCStatus(span, err)
		recordRPCDuration(ctx, duration, started, method, err)
		return err
	}, nil
}

func recordRPCStatus(span trace.Span, err error) {
	code := status.Code(err)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
	if err != nil {
		span.SetStatus(otelcodes.Error, code.String())
	}
}

func recordRPCDuration(ctx context.Context, instrument metric.Float64Histogram, started time.Time, method string, err error) {
	instrument.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", strings.TrimPrefix(method, "/")),
		attribute.Int("rpc.grpc.status_code", int(status.Code(err))),
	))
}

type metadataCarrier metadata.MD

func (m metadataCarrier) Get(key string) string {
	for _, value := range metadata.MD(m).Get(key) {
		return value
	}
	return ""
}

func (m metadataCarrier) Set(key, value string) { metadata.MD(m).Set(key, value) }

func (m metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}
