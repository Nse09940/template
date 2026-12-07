package listpositions

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/grpc/trip/convert"
	"github.com/Nse09940/template/internal/grpc/trip/domainerror"
	"github.com/Nse09940/template/internal/model"
)

type Usecase interface {
	List(ctx context.Context, id uuid.UUID, filter model.PositionFilter) ([]model.Position, error)
}

type Handler struct {
	usecase Usecase
	logger  *slog.Logger
}

func New(usecase Usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	from, err := convert.ReadTime("from", req.GetFrom())
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	to, err := convert.ReadTime("to", req.GetTo())
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	positions, err := h.usecase.List(ctx, id, model.PositionFilter{From: from, To: to, Limit: req.GetLimit()})
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	reply := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, point := range positions {
		reply.Positions = append(reply.Positions, convert.Position(point))
	}
	return reply, nil
}
