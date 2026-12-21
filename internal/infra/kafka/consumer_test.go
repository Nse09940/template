package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProcessPartitionsIndependentlyAndInOrder(t *testing.T) {
	t.Parallel()

	const topic = "commands"
	blocked := make(chan struct{})
	unblock := make(chan struct{})
	rejected := errors.New("DLQ unavailable")
	first := &kgo.Record{Topic: topic, Partition: 0, Offset: 3}
	bad := &kgo.Record{Topic: topic, Partition: 0, Offset: 4}
	later := &kgo.Record{Topic: topic, Partition: 0, Offset: 5}
	other := &kgo.Record{Topic: topic, Partition: 1, Offset: 2}
	c := &Consumer{handle: func(ctx context.Context, record *kgo.Record) error {
		switch record {
		case first:
			close(blocked)
			select {
			case <-unblock:
			case <-ctx.Done():
				return ctx.Err()
			}
		case bad:
			select {
			case <-unblock:
			default:
				t.Error("second record processed before the first completed")
			}
			return rejected
		case later:
			t.Error("processed beyond a record whose DLQ write failed")
		case other:
			select {
			case <-blocked:
				close(unblock)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	fetches := kgo.Fetches{
		{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{
			{Partition: 0, Records: []*kgo.Record{first}},
		}}}},
		{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{
			{Partition: 0, Records: []*kgo.Record{bad, later}}, {Partition: 1, Records: []*kgo.Record{other}},
		}}}},
	}
	ready, err := c.process(ctx, ctx, fetches)
	if !errors.Is(err, rejected) || len(ready) != 2 {
		t.Fatalf("ready = %v, error = %v", ready, err)
	}
	for _, record := range ready {
		if record != first && record != other {
			t.Fatalf("unsafe offset selected for commit: %v", record)
		}
	}
}

func TestShutdownStopsIntakeAfterCurrentCommand(t *testing.T) {
	t.Parallel()
	pollCtx, stop := context.WithCancel(t.Context())
	defer stop()
	first := &kgo.Record{Offset: 3}
	later := &kgo.Record{Offset: 4}
	c := &Consumer{handle: func(ctx context.Context, record *kgo.Record) error {
		if record != first {
			t.Error("started another message during shutdown")
		}
		stop()
		return ctx.Err()
	}}
	ready, err := c.processPartition(pollCtx, t.Context(), []*kgo.Record{first, later})
	if ready != first || err != nil {
		t.Fatalf("shutdown frontier = %v, %v, want the completed first record", ready, err)
	}
}
