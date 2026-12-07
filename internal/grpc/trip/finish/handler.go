package finish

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
	Finish(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

type Handler struct {
	usecase Usecase
	logger  *slog.Logger
}

func New(usecase Usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	value, err := h.usecase.Finish(ctx, id)
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	return convert.Trip(value), nil
}
