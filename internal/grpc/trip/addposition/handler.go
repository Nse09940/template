package addposition

import (
	"context"
	"log/slog"

	"github.com/Nse09940/template/internal/domain/trip"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/grpc/trip/convert"
	"github.com/Nse09940/template/internal/grpc/trip/domainerror"
	"github.com/Nse09940/template/internal/model"
)

type Usecase interface {
	Save(ctx context.Context, position model.Position) (model.Position, error)
}

type Handler struct {
	usecase Usecase
	logger  *slog.Logger
}

func New(usecase Usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	position, err := decode(req)
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	saved, err := h.usecase.Save(ctx, position)
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	return convert.Position(saved), nil
}

func decode(req *tripv1.AddPositionRequest) (model.Position, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return model.Position{}, err
	}
	point, err := convert.Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return model.Position{}, err
	}
	at, err := convert.ReadTime("recorded_at", req.GetRecordedAt())
	if err != nil {
		return model.Position{}, err
	}
	if at == nil {
		return model.Position{}, &trip.ValidationError{Field: "recorded_at", Message: "is required"}
	}
	return model.Position{TripID: id, Coordinates: point, RecordedAt: *at}, nil
}
