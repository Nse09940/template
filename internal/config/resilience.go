package config

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/Nse09940/template/internal/infra/retry"
)

func (cfg *Config) loadPushResilience() error {
	var err error
	if cfg.PushAttemptTimeout, err = durationWithDefault("PUSH_ATTEMPT_TIMEOUT", "300ms"); err != nil {
		return err
	}
	if cfg.PushRetry, err = loadRetry("PUSH"); err != nil {
		return err
	}
	if cfg.PushRateRPS, err = finiteFloat("PUSH_RATE_LIMIT_RPS", "10"); err != nil {
		return err
	}
	if cfg.PushRateRPS <= 0 {
		return fmt.Errorf("PUSH_RATE_LIMIT_RPS must be positive")
	}
	if cfg.PushRateBurst, err = positiveInt("PUSH_RATE_LIMIT_BURST", "4"); err != nil {
		return err
	}
	if cfg.PushBreakerFailures, err = positiveInt("PUSH_BREAKER_FAILURE_THRESHOLD", "5"); err != nil {
		return err
	}
	if cfg.PushBreakerOpen, err = durationWithDefault("PUSH_BREAKER_OPEN_TIMEOUT", "5s"); err != nil {
		return err
	}
	cfg.PushBreakerSuccesses, err = positiveInt("PUSH_BREAKER_SUCCESS_THRESHOLD", "2")
	return err
}

func (cfg *Config) loadDelivery() error {
	var err error
	if cfg.BrokerAttemptTimeout, err = durationWithDefault("BROKER_ATTEMPT_TIMEOUT", "700ms"); err != nil {
		return err
	}
	if cfg.BrokerRetry, err = loadRetry("BROKER"); err != nil {
		return err
	}
	if cfg.OutboxPollInterval, err = durationWithDefault("OUTBOX_POLL_INTERVAL", "1s"); err != nil {
		return err
	}
	if cfg.OutboxBatchSize, err = positiveInt("OUTBOX_BATCH_SIZE", "10"); err != nil {
		return err
	}
	if cfg.BrokerRequestTimeout > (math.MaxInt64-cfg.DatabaseQueryTimeout)/time.Duration(cfg.OutboxBatchSize) {
		return fmt.Errorf("OUTBOX_BATCH_SIZE and BROKER_REQUEST_TIMEOUT exceed the transaction time range")
	}
	cfg.OutboxTxTimeout = cfg.DatabaseQueryTimeout + time.Duration(cfg.OutboxBatchSize)*cfg.BrokerRequestTimeout
	return nil
}

func loadRetry(prefix string) (retry.Config, error) {
	var cfg retry.Config
	var err error
	if cfg.MaxAttempts, err = positiveInt(prefix+"_RETRY_MAX_ATTEMPTS", "3"); err != nil {
		return cfg, err
	}
	if cfg.Initial, err = durationWithDefault(prefix+"_BACKOFF_INITIAL", "100ms"); err != nil {
		return cfg, err
	}
	if cfg.Max, err = durationWithDefault(prefix+"_BACKOFF_MAX", "2s"); err != nil {
		return cfg, err
	}
	if cfg.Max < cfg.Initial {
		return cfg, fmt.Errorf("%s_BACKOFF_MAX must be at least %s_BACKOFF_INITIAL", prefix, prefix)
	}
	if cfg.Multiplier, err = finiteFloat(prefix+"_BACKOFF_MULTIPLIER", "2.0"); err != nil {
		return cfg, err
	}
	if cfg.Multiplier < 1 {
		return cfg, fmt.Errorf("%s_BACKOFF_MULTIPLIER must be at least 1", prefix)
	}
	if cfg.Jitter, err = finiteFloat(prefix+"_BACKOFF_JITTER", "0.2"); err != nil {
		return cfg, err
	}
	if cfg.Jitter < 0 || cfg.Jitter > 1 {
		return cfg, fmt.Errorf("%s_BACKOFF_JITTER must be between 0 and 1", prefix)
	}
	return cfg, nil
}

func finiteFloat(name, fallback string) (float64, error) {
	value, err := strconv.ParseFloat(envOrDefault(name, fallback), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("%s must be a finite number", name)
	}
	return value, nil
}
