package positionstream_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
)

func TestSubscribeCannotMissConcurrentFinish(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	checking := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := positionstream.New(pendingLookup{checking: checking}, 2)
	defer hub.Shutdown()

	result := make(chan error, 1)
	go func() {
		sub, err := hub.Subscribe(ctx, id)
		if sub != nil {
			sub.Close()
		}
		result <- err
	}()

	select {
	case <-checking:
	case <-ctx.Done():
		t.Fatal("subscription did not start checking trip status")
	}
	release, err := hub.Lock(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	hub.Finish(id)
	release()

	select {
	case err := <-result:
		if !errors.Is(err, trip.ErrTripCompleted) {
			t.Fatalf("racing subscription returned %v, want ErrTripCompleted", err)
		}
	case <-ctx.Done():
		t.Fatal("finish did not wake the pending subscription")
	}
}

type pendingLookup struct{ checking chan struct{} }

func (p pendingLookup) Get(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	close(p.checking)
	<-ctx.Done()
	return model.Trip{ID: id, Status: trip.StatusActive}, ctx.Err()
}
