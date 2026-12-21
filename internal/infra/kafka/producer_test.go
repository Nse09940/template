package kafka

import (
	"context"
	"fmt"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRetryableKafkaPublishErrors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{err: context.DeadlineExceeded, want: true},
		{err: syscall.ECONNREFUSED, want: true},
		{err: kerr.NotLeaderForPartition, want: true},
		{err: kgo.ErrMaxBuffered, want: true},
		{err: context.Canceled},
		{err: kerr.TopicAuthorizationFailed},
		{err: kerr.MessageTooLarge},
		{err: kgo.ErrClientClosed},
	} {
		if got := isRetryablePublishError(fmt.Errorf("publish record: %w", tt.err)); got != tt.want {
			t.Errorf("retry %v = %v, want %v", tt.err, got, tt.want)
		}
	}
}
