package positionstream

import (
	"context"

	"github.com/google/uuid"
)

type tripGate struct {
	taken chan struct{}
	users int
}

// Lock orders a trip's writes through both the commit and the notification.
// Changes for other trips can run concurrently.
func (h *Hub) Lock(ctx context.Context, id uuid.UUID) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	gate := h.gates[id]
	if gate == nil {
		gate = &tripGate{taken: make(chan struct{}, 1)}
		h.gates[id] = gate
	}
	gate.users++
	h.mu.Unlock()

	select {
	case gate.taken <- struct{}{}:
		return func() {
			<-gate.taken
			h.releaseGate(id, gate)
		}, nil
	case <-ctx.Done():
		h.releaseGate(id, gate)
		return nil, ctx.Err()
	}
}

func (h *Hub) releaseGate(id uuid.UUID, gate *tripGate) {
	h.mu.Lock()
	defer h.mu.Unlock()
	gate.users--
	if gate.users == 0 {
		delete(h.gates, id)
	}
}
