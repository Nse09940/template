package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/Nse09940/template/internal/config"
	"github.com/Nse09940/template/internal/consumer/tripcommands"
	"github.com/Nse09940/template/internal/gateway/push"
	"github.com/Nse09940/template/internal/gateway/tripevents"
	"github.com/Nse09940/template/internal/generated"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	rpctrip "github.com/Nse09940/template/internal/grpc/trip"
	"github.com/Nse09940/template/internal/grpc/trip/watchpositions"
	transport "github.com/Nse09940/template/internal/http"
	"github.com/Nse09940/template/internal/http/middleware"
	createhandler "github.com/Nse09940/template/internal/http/trip/create"
	createpositionhandler "github.com/Nse09940/template/internal/http/trip/createposition"
	finishhandler "github.com/Nse09940/template/internal/http/trip/finish"
	gethandler "github.com/Nse09940/template/internal/http/trip/get"
	listpositionshandler "github.com/Nse09940/template/internal/http/trip/listpositions"
	"github.com/Nse09940/template/internal/infra/kafka"
	"github.com/Nse09940/template/internal/infra/postgres"
	"github.com/Nse09940/template/internal/infra/postgres/transaction"
	"github.com/Nse09940/template/internal/infra/retry"
	"github.com/Nse09940/template/internal/infra/telemetry"
	outboxrepo "github.com/Nse09940/template/internal/repository/outbox"
	repository "github.com/Nse09940/template/internal/repository/trip"
	createusecase "github.com/Nse09940/template/internal/usecase/trip/create"
	createpositionusecase "github.com/Nse09940/template/internal/usecase/trip/createposition"
	finishusecase "github.com/Nse09940/template/internal/usecase/trip/finish"
	getusecase "github.com/Nse09940/template/internal/usecase/trip/get"
	listpositionsusecase "github.com/Nse09940/template/internal/usecase/trip/listpositions"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
	"github.com/Nse09940/template/internal/worker/outbox"
	"github.com/Nse09940/template/internal/worker/positions"
)

type Container struct {
	server    *http.Server
	rpc       *grpc.Server
	rpcHealth *health.Server
	rpcAddr   string
	pool      *pgxpool.Pool
	positions *positions.Pool
	streams   *positionstream.Hub
	push      *push.Client
	producer  *kafka.Producer
	commands  *kafka.Consumer
	outbox    *outbox.Worker
	lag       metric.Registration
	telemetry *telemetry.Telemetry
	logger    *slog.Logger
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	signals, err := telemetry.New(ctx, cfg.LogLevel)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}
	app := &Container{telemetry: signals, logger: signals.Logger}
	if err := app.configure(ctx, cfg); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		return nil, errors.Join(err, app.Close(cleanupCtx))
	}
	return app, nil
}

func (c *Container) configure(ctx context.Context, cfg config.Config) error {
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	poolConfig.MaxConns = cfg.DatabaseMaxConns
	poolConfig.MinConns = cfg.DatabaseMinConns
	poolConfig.MaxConnLifetime = cfg.DatabaseMaxConnLifetime
	poolConfig.ConnConfig.ConnectTimeout = cfg.DatabaseConnectTimeout
	dbTracer, err := postgres.NewTracer(c.telemetry.TracerProvider, c.telemetry.MeterProvider)
	if err != nil {
		return err
	}
	poolConfig.ConnConfig.Tracer = dbTracer
	connectCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	c.pool, err = pgxpool.NewWithConfig(connectCtx, poolConfig)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	if err := c.pool.Ping(connectCtx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	repo := repository.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	if err := c.telemetry.ObserveActiveTrips(repo); err != nil {
		return err
	}
	if err := c.configurePositionPolling(cfg, repo); err != nil {
		return err
	}
	tx := transaction.NewTxManager(c.pool, cfg.DatabaseQueryTimeout, c.logger)
	create := createusecase.New(repo, tx, c.logger, c.telemetry)
	outgoing := outboxrepo.New(c.pool, cfg.DatabaseQueryTimeout)
	events, err := c.configureBroker(cfg, create, outgoing)
	if err != nil {
		return err
	}
	get := getusecase.New(repo)
	c.streams = positionstream.New(get, cfg.PositionStreamBuffer)
	finish := finishusecase.New(repo, tx, c.logger, c.telemetry, events, c.streams)
	createPosition := createpositionusecase.New(repo, tx, c.positions, c.telemetry, c.streams, time.Now)
	listPositions := listpositionsusecase.New(repo)
	watch := watchpositions.New(c.streams, cfg.PositionStreamDrain, c.logger)
	rpc := rpctrip.New(c.logger, create, get, finish, createPosition, listPositions, watch)
	if err := c.configureRPC(cfg.GRPCAddr, rpc); err != nil {
		return err
	}
	handler := transport.NewHandler(
		createhandler.New(create, c.logger),
		gethandler.New(get, c.logger),
		finishhandler.New(finish, c.logger),
		createpositionhandler.New(createPosition, c.logger),
		listpositionshandler.New(listPositions, c.logger),
		c.pool, cfg.DatabaseQueryTimeout, c.logger,
	)
	router := chi.NewRouter()
	api.HandlerWithOptions(handler, api.ChiServerOptions{BaseRouter: router, ErrorHandlerFunc: handler.ParameterError})
	instrumented, err := middleware.Wrap(router, c.logger, c.telemetry.TracerProvider, c.telemetry.MeterProvider)
	if err != nil {
		return fmt.Errorf("configure HTTP middleware: %w", err)
	}
	c.server = &http.Server{Addr: cfg.HTTPAddr, Handler: instrumented, ReadTimeout: cfg.HTTPReadTimeout, ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout}
	return nil
}

func (c *Container) configureRPC(addr string, service *rpctrip.Server) error {
	options, err := telemetry.RPCServerOptions(
		c.telemetry.TracerProvider.Tracer("trip-service/grpc"),
		c.telemetry.MeterProvider.Meter("trip-service/grpc"), c.logger,
	)
	if err != nil {
		return fmt.Errorf("configure gRPC middleware: %w", err)
	}
	c.rpcAddr = addr
	c.rpc = grpc.NewServer(options...)
	tripv1.RegisterTripServiceServer(c.rpc, service)
	c.rpcHealth = health.NewServer()
	c.rpcHealth.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(c.rpc, c.rpcHealth)
	reflection.Register(c.rpc)
	return nil
}

func (c *Container) configureBroker(
	cfg config.Config, create *createusecase.Usecase, outgoing *outboxrepo.Repository,
) (*tripevents.Producer, error) {
	meter := c.telemetry.MeterProvider.Meter("trip-service/kafka")
	tracer := c.telemetry.TracerProvider.Tracer("trip-service/kafka")
	retries, err := retry.New(cfg.BrokerRetry, "kafka.publish", meter)
	if err != nil {
		return nil, err
	}
	c.producer, err = kafka.NewProducer(cfg.BrokerBrokers, cfg.BrokerRequestTimeout, cfg.BrokerAttemptTimeout, retries, tracer, meter)
	if err != nil {
		return nil, err
	}
	c.lag, err = c.producer.ObserveLag(meter, c.logger, cfg.ConsumerGroup, cfg.TripCommandsTopic)
	if err != nil {
		return nil, fmt.Errorf("observe Kafka consumer lag: %w", err)
	}
	handler, err := tripcommands.New(create, c.producer, cfg.TripCommandsDLQTopic, c.logger, tracer, meter)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka trip command handler: %w", err)
	}
	c.commands, err = kafka.NewConsumer(cfg.BrokerBrokers, cfg.ConsumerGroup, cfg.TripCommandsTopic,
		cfg.ConsumerWorkers, cfg.BrokerRequestTimeout, c.logger, handler.Handle)
	if err != nil {
		return nil, err
	}
	events, err := tripevents.New(c.producer, outgoing, cfg.TripEventsTopic, c.logger, meter)
	if err != nil {
		return nil, err
	}
	batchTx := transaction.NewTxManager(c.pool, cfg.OutboxTxTimeout, c.logger)
	c.outbox, err = outbox.New(outbox.Config{PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize},
		outgoing, batchTx, events, retries, c.logger, meter)
	if err != nil {
		return nil, fmt.Errorf("configure outbox publisher: %w", err)
	}
	return events, nil
}

func (c *Container) configurePositionPolling(cfg config.Config, repo *repository.Repository) error {
	meter := c.telemetry.MeterProvider.Meter("trip-service/push")
	interceptor, err := telemetry.RPCClientInterceptor(
		c.telemetry.TracerProvider.Tracer("trip-service/push"),
		meter,
	)
	if err != nil {
		return fmt.Errorf("configure Push Service middleware: %w", err)
	}
	retries, err := retry.New(cfg.PushRetry, "push.request_position", meter)
	if err != nil {
		return err
	}
	c.push, err = push.New(cfg.PushGRPCAddr, push.Config{
		RequestTimeout: cfg.PushRequestTimeout, AttemptTimeout: cfg.PushAttemptTimeout,
		RateRPS: cfg.PushRateRPS, RateBurst: cfg.PushRateBurst,
		BreakerFailures: cfg.PushBreakerFailures, BreakerOpen: cfg.PushBreakerOpen, BreakerSuccesses: cfg.PushBreakerSuccesses,
	}, retries, meter, interceptor)
	if err != nil {
		return fmt.Errorf("configure Push Service: %w", err)
	}
	c.positions, err = positions.New(positions.Config{
		CheckInterval:  cfg.PositionCheckInterval,
		StaleAfter:     cfg.PositionStaleAfter,
		RequestTimeout: cfg.PushRequestTimeout,
		Workers:        cfg.PositionWorkers,
		QueueSize:      cfg.PositionQueueSize,
	}, repo, c.push, c.logger,
		c.telemetry.TracerProvider.Tracer("trip-service/positions"),
		c.telemetry.MeterProvider.Meter("trip-service/positions"))
	if err != nil {
		return fmt.Errorf("configure position polling: %w", err)
	}
	return nil
}

func (c *Container) Run(ctx context.Context) error {
	var listen net.ListenConfig
	httpListener, err := listen.Listen(ctx, "tcp", c.server.Addr)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	rpcListener, err := listen.Listen(ctx, "tcp", c.rpcAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("listen for gRPC: %w", err), httpListener.Close())
	}
	// Keep the workers alive until the request handlers drain.
	background := context.WithoutCancel(ctx)
	c.positions.Start(background)
	c.commands.Start(background)
	c.outbox.Start(background)
	failures := make(chan error, 2)
	go func() {
		c.logger.InfoContext(ctx, "HTTP server started", "address", httpListener.Addr())
		if err := c.server.Serve(httpListener); !errors.Is(err, http.ErrServerClosed) {
			failures <- fmt.Errorf("serve HTTP: %w", err)
		}
	}()
	go func() {
		c.logger.InfoContext(ctx, "gRPC server started", "address", rpcListener.Addr())
		if err := c.rpc.Serve(rpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			failures <- fmt.Errorf("serve gRPC: %w", err)
		}
	}()
	select {
	case <-ctx.Done():
		return nil
	case err := <-failures:
		return err
	}
}

func (c *Container) Close(ctx context.Context) error {
	closeErr := c.stopServers(ctx)
	if c.commands != nil {
		closeErr = errors.Join(closeErr, c.commands.Shutdown(ctx))
	}
	if c.positions != nil {
		if err := c.positions.Shutdown(ctx); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("shutdown position polling: %w", err))
		}
	}
	if c.outbox != nil {
		if err := c.outbox.Shutdown(ctx); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("shutdown outbox publisher: %w", err))
		}
	}
	if c.lag != nil {
		closeErr = errors.Join(closeErr, c.lag.Unregister())
	}
	if c.producer != nil {
		closeErr = errors.Join(closeErr, closeWithinDeadline(ctx, c.producer.Close))
	}
	if c.push != nil {
		closeErr = errors.Join(closeErr, c.push.Close())
	}
	if c.telemetry != nil {
		closeErr = errors.Join(closeErr, c.telemetry.Shutdown(ctx))
	}
	if c.pool != nil {
		closeErr = errors.Join(closeErr, closeWithinDeadline(ctx, c.pool.Close))
	}
	return closeErr
}

func (c *Container) stopServers(ctx context.Context) error {
	if c.streams != nil {
		c.streams.Shutdown()
	}
	rpcDone := make(chan error, 1)
	go func() {
		if c.rpc == nil {
			rpcDone <- nil
			return
		}
		c.rpcHealth.Shutdown()
		err := closeWithinDeadline(ctx, c.rpc.GracefulStop)
		if err != nil {
			c.rpc.Stop()
			err = fmt.Errorf("shutdown gRPC server: %w", err)
		}
		rpcDone <- err
	}()
	var httpErr error
	if c.server != nil {
		if err := c.server.Shutdown(ctx); err != nil {
			httpErr = errors.Join(fmt.Errorf("shutdown HTTP server: %w", err), c.server.Close())
		}
		c.logger.InfoContext(ctx, "HTTP server stopped")
	}
	return errors.Join(httpErr, <-rpcDone)
}

func closeWithinDeadline(ctx context.Context, closeFn func()) error {
	done := make(chan struct{})
	go func() {
		closeFn()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
