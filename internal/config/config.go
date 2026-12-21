package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Nse09940/template/internal/infra/retry"
)

type Config struct {
	HTTPAddr              string
	HTTPReadTimeout       time.Duration
	HTTPReadHeaderTimeout time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration
	GRPCAddr              string
	LogLevel              string
	ShutdownTimeout       time.Duration

	DatabaseURL             string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration

	PositionCheckInterval time.Duration
	PositionStaleAfter    time.Duration
	PositionWorkers       int
	PositionQueueSize     int
	PositionStreamBuffer  int
	PositionStreamDrain   time.Duration
	PushGRPCAddr          string
	PushRequestTimeout    time.Duration
	PushAttemptTimeout    time.Duration
	PushRetry             retry.Config
	PushRateRPS           float64
	PushRateBurst         int
	PushBreakerFailures   int
	PushBreakerOpen       time.Duration
	PushBreakerSuccesses  int

	BrokerBrokers        []string
	BrokerRequestTimeout time.Duration
	BrokerAttemptTimeout time.Duration
	BrokerRetry          retry.Config
	TripEventsTopic      string
	TripCommandsTopic    string
	TripCommandsDLQTopic string
	ConsumerGroup        string
	ConsumerWorkers      int

	OutboxPollInterval time.Duration
	OutboxBatchSize    int
	OutboxTxTimeout    time.Duration
}

func Load() (Config, error) {
	var cfg Config
	var err error

	if cfg.HTTPAddr, err = required("HTTP_ADDR"); err != nil {
		return Config{}, err
	}
	if cfg.GRPCAddr, err = required("GRPC_ADDR"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPReadTimeout, err = duration("HTTP_READ_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPReadHeaderTimeout, err = duration("HTTP_READ_HEADER_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPWriteTimeout, err = duration("HTTP_WRITE_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPIdleTimeout, err = duration("HTTP_IDLE_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.LogLevel, err = required("LOG_LEVEL"); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = duration("SHUTDOWN_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseURL, err = required("DATABASE_URL"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMaxConns, err = positiveInt32("DATABASE_MAX_CONNS"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMinConns, err = nonNegativeInt32("DATABASE_MIN_CONNS"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMaxConnLifetime, err = duration("DATABASE_MAX_CONN_LIFETIME"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseConnectTimeout, err = duration("DATABASE_CONNECT_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseQueryTimeout, err = duration("DATABASE_QUERY_TIMEOUT"); err != nil {
		return Config{}, err
	}

	if cfg.DatabaseMinConns > cfg.DatabaseMaxConns {
		return Config{}, fmt.Errorf(
			"DATABASE_MIN_CONNS (%d) must not exceed DATABASE_MAX_CONNS (%d)",
			cfg.DatabaseMinConns,
			cfg.DatabaseMaxConns,
		)
	}

	if err := cfg.loadPositions(); err != nil {
		return Config{}, err
	}
	if err := cfg.loadBroker(); err != nil {
		return Config{}, err
	}
	if err := cfg.loadPushResilience(); err != nil {
		return Config{}, err
	}
	if err := cfg.loadDelivery(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (cfg *Config) loadPositions() error {
	var err error
	if cfg.PositionCheckInterval, err = durationWithDefault("POSITION_CHECK_INTERVAL", "30s"); err != nil {
		return err
	}
	if cfg.PositionStaleAfter, err = durationWithDefault("POSITION_STALE_AFTER", "60s"); err != nil {
		return err
	}
	if cfg.PositionWorkers, err = positiveInt("POSITION_WORKERS", "4"); err != nil {
		return err
	}
	if cfg.PositionQueueSize, err = positiveInt("POSITION_QUEUE_SIZE", "100"); err != nil {
		return err
	}
	if cfg.PushGRPCAddr, err = required("PUSH_GRPC_ADDR"); err != nil {
		return err
	}
	if cfg.PushRequestTimeout, err = durationWithDefault("PUSH_REQUEST_TIMEOUT", "1s"); err != nil {
		return err
	}
	return cfg.loadPositionStream()
}

func (cfg *Config) loadPositionStream() error {
	var err error
	if cfg.PositionStreamBuffer, err = positiveInt("POSITION_STREAM_BUFFER", "32"); err != nil {
		return err
	}
	cfg.PositionStreamDrain, err = durationWithDefault("POSITION_STREAM_DRAIN_TIMEOUT", "1s")
	return err
}

func (cfg *Config) loadBroker() error {
	brokers, err := required("BROKER_BROKERS")
	if err != nil {
		return err
	}
	for broker := range strings.SplitSeq(brokers, ",") {
		addr := strings.TrimSpace(broker)
		if addr == "" {
			return fmt.Errorf("BROKER_BROKERS contains an empty address")
		}
		cfg.BrokerBrokers = append(cfg.BrokerBrokers, addr)
	}
	if cfg.BrokerRequestTimeout, err = duration("BROKER_REQUEST_TIMEOUT"); err != nil {
		return err
	}
	if cfg.TripEventsTopic, err = required("TRIP_EVENTS_TOPIC"); err != nil {
		return err
	}
	if cfg.TripCommandsTopic, err = required("TRIP_COMMANDS_TOPIC"); err != nil {
		return err
	}
	if cfg.TripCommandsDLQTopic, err = required("TRIP_COMMANDS_DLQ_TOPIC"); err != nil {
		return err
	}
	if cfg.TripEventsTopic == cfg.TripCommandsTopic || cfg.TripEventsTopic == cfg.TripCommandsDLQTopic ||
		cfg.TripCommandsTopic == cfg.TripCommandsDLQTopic {
		return fmt.Errorf("events, commands and DLQ topics must be distinct")
	}
	if cfg.ConsumerGroup, err = required("CONSUMER_GROUP"); err != nil {
		return err
	}
	cfg.ConsumerWorkers, err = positiveInt("CONSUMER_WORKERS", "4")
	return err
}

func durationWithDefault(name, fallback string) (time.Duration, error) {
	return parseDuration(name, envOrDefault(name, fallback))
}

func envOrDefault(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func positiveInt(name, fallback string) (int, error) {
	value, err := strconv.ParseInt(envOrDefault(name, fallback), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s must be a 32-bit integer: %w", name, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return int(value), nil
}

func required(name string) (string, error) {
	value, ok := os.LookupEnv(name)
	if !ok || value == "" {
		return "", fmt.Errorf("%s is required", name)
	}

	return value, nil
}

func duration(name string) (time.Duration, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}

	return parseDuration(name, value)
}

func parseDuration(name, value string) (time.Duration, error) {
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration: %w", name, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}

	return parsed, nil
}

func positiveInt32(name string) (int32, error) {
	value, err := nonNegativeInt32(name)
	if err != nil {
		return 0, err
	}
	if value == 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}

	return value, nil
}

func nonNegativeInt32(name string) (int32, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}

	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s must be a 32-bit integer: %w", name, err)
	}
	if parsed < 0 {
		return 0, fmt.Errorf("%s must not be negative", name)
	}

	return int32(parsed), nil
}
