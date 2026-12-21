package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Consumer struct {
	options     []kgo.Opt
	timeout     time.Duration
	batchSize   int
	logger      *slog.Logger
	handle      func(context.Context, *kgo.Record) error
	stopPolling context.CancelFunc
	abortWork   context.CancelFunc
	done        chan struct{}
}

func NewConsumer(brokers []string, group, topic string, workers int, timeout time.Duration,
	logger *slog.Logger, handle func(context.Context, *kgo.Record) error,
) (*Consumer, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), kgo.RequestTimeoutOverhead(timeout),
	}
	if err := kgo.ValidateOpts(options...); err != nil {
		return nil, fmt.Errorf("configure Kafka consumer: %w", err)
	}
	return &Consumer{options: options, timeout: timeout, batchSize: workers, logger: logger, handle: handle}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	pollCtx, stopPolling := context.WithCancel(ctx)
	workCtx, abortWork := context.WithCancel(context.WithoutCancel(ctx))
	c.stopPolling = stopPolling
	c.abortWork = abortWork
	c.done = make(chan struct{})
	go c.run(pollCtx, workCtx)
}

func (c *Consumer) Shutdown(ctx context.Context) error {
	if c.done == nil {
		return nil
	}
	c.stopPolling()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.abortWork()
		return ctx.Err()
	}
}

func (c *Consumer) run(pollCtx, workCtx context.Context) {
	defer close(c.done)
	defer c.abortWork()

	for pollCtx.Err() == nil {
		if err := c.consume(pollCtx, workCtx); err != nil {
			c.logger.ErrorContext(pollCtx, "Kafka consumer will rejoin from committed offsets", "error", err)
		}
		delay := time.NewTimer(c.timeout)
		select {
		case <-pollCtx.Done():
			delay.Stop()
		case <-delay.C:
		}
	}
}

func (c *Consumer) consume(pollCtx, workCtx context.Context) error {
	clientCtx, cancelClient := context.WithCancel(workCtx)
	options := append(slices.Clone(c.options), kgo.WithContext(clientCtx))
	client, err := kgo.NewClient(options...)
	if err != nil {
		cancelClient()
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer func() {
		leaveCtx, cancel := context.WithTimeout(workCtx, c.timeout)
		_ = client.LeaveGroupContext(leaveCtx)
		cancel()
		// JoinGroup and SyncGroup use the client's context. Cancel it after
		// the final commit and bounded leave, so Close cannot wait on a stuck join.
		cancelClient()
		client.CloseAllowingRebalance()
	}()

	for pollCtx.Err() == nil {
		err := c.poll(pollCtx, workCtx, client)
		client.AllowRebalance()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) poll(pollCtx, workCtx context.Context, client *kgo.Client) error {
	fetches := client.PollRecords(pollCtx, c.batchSize)
	if pollCtx.Err() != nil {
		return nil
	}
	ready, processErr := c.process(pollCtx, workCtx, fetches)
	if err := fetches.Err(); err != nil {
		processErr = errors.Join(processErr, fmt.Errorf("fetch Kafka records: %w", err))
	}
	if len(ready) == 0 {
		return processErr
	}
	commitCtx, cancel := context.WithTimeout(workCtx, c.timeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, ready...); err != nil {
		return errors.Join(processErr, fmt.Errorf("commit Kafka offsets: %w", err))
	}
	return processErr
}

func (c *Consumer) process(pollCtx, workCtx context.Context, fetches kgo.Fetches) ([]*kgo.Record, error) {
	type result struct {
		ready *kgo.Record
		err   error
	}

	// This consumer subscribes to one topic. Combine separate fetches of the
	// same partition so that a partition always has exactly one worker per poll.
	partitions := make(map[int32][]*kgo.Record)
	fetches.EachRecord(func(record *kgo.Record) {
		partitions[record.Partition] = append(partitions[record.Partition], record)
	})
	results := make(chan result, len(partitions))
	var workers sync.WaitGroup
	for _, records := range partitions {
		workers.Go(func() {
			ready, err := c.processPartition(pollCtx, workCtx, records)
			results <- result{ready: ready, err: err}
		})
	}
	workers.Wait()
	close(results)
	var ready []*kgo.Record
	var processErr error
	for result := range results {
		if result.ready != nil {
			ready = append(ready, result.ready)
		}
		processErr = errors.Join(processErr, result.err)
	}
	return ready, processErr
}

func (c *Consumer) processPartition(pollCtx, workCtx context.Context, records []*kgo.Record) (*kgo.Record, error) {
	var ready *kgo.Record
	for _, record := range records {
		if pollCtx.Err() != nil {
			break
		}
		if err := c.handle(workCtx, record); err != nil {
			return ready, err
		}
		ready = record
	}
	return ready, nil
}
