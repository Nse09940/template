package positionstream

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/model"
)

var (
	ErrFinished       = errors.New("trip finished")
	ErrSlowSubscriber = errors.New("position subscriber buffer is full")
	ErrShutdown       = errors.New("position streams are shutting down")
)

type tripLookup interface {
	Get(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

type Hub struct {
	mu          sync.Mutex
	subscribers map[uuid.UUID]map[*Subscription]struct{}
	gates       map[uuid.UUID]*tripGate
	trips       tripLookup
	buffer      int
	stopped     chan struct{}
}

type Subscription struct {
	hub     *Hub
	id      uuid.UUID
	updates chan model.Position
	ctx     context.Context
	stop    context.CancelCauseFunc
}

func New(trips tripLookup, buffer int) *Hub {
	return &Hub{
		subscribers: make(map[uuid.UUID]map[*Subscription]struct{}),
		gates:       make(map[uuid.UUID]*tripGate),
		trips:       trips,
		buffer:      buffer,
		stopped:     make(chan struct{}),
	}
}

func (h *Hub) Subscribe(ctx context.Context, id uuid.UUID) (*Subscription, error) {
	// Register first so a concurrent finish cannot slip past the status read.
	sub, err := h.register(ctx, id)
	if err != nil {
		return nil, err
	}
	value, err := h.trips.Get(sub.ctx, id)
	if cause := sub.Cause(); cause != nil {
		err = cause
		if errors.Is(cause, ErrFinished) {
			err = trip.ErrTripCompleted
		}
	}
	if err == nil && value.Status == trip.StatusCompleted {
		err = trip.ErrTripCompleted
	}
	if err != nil {
		sub.Close()
		return nil, err
	}
	return sub, nil
}

func (h *Hub) register(ctx context.Context, id uuid.UUID) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stopped:
		return nil, ErrShutdown
	default:
	}
	ctx, stop := context.WithCancelCause(ctx)
	sub := &Subscription{hub: h, id: id, updates: make(chan model.Position, h.buffer), ctx: ctx, stop: stop}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[*Subscription]struct{})
	}
	h.subscribers[id][sub] = struct{}{}
	return sub, nil
}

func (s *Subscription) Positions() <-chan model.Position { return s.updates }
func (s *Subscription) Done() <-chan struct{}            { return s.ctx.Done() }
func (s *Subscription) Cause() error                     { return context.Cause(s.ctx) }

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.remove(s, context.Canceled)
}

// Publish and Finish are called with the trip's gate held, after the database commit.
func (h *Hub) Publish(position model.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subscribers[position.TripID] {
		select {
		case sub.updates <- position:
		default:
			h.remove(sub, ErrSlowSubscriber)
		}
	}
}

func (h *Hub) Finish(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subscribers[id] {
		h.remove(sub, ErrFinished)
	}
}

func (h *Hub) remove(sub *Subscription, cause error) {
	subs := h.subscribers[sub.id]
	if _, ok := subs[sub]; !ok {
		return
	}
	delete(subs, sub)
	if len(subs) == 0 {
		delete(h.subscribers, sub.id)
	}
	sub.stop(cause)
	close(sub.updates)
}

func (h *Hub) Done() <-chan struct{} { return h.stopped }

func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stopped:
		return
	default:
		close(h.stopped)
	}
	for _, subs := range h.subscribers {
		for sub := range subs {
			h.remove(sub, ErrShutdown)
		}
	}
}
