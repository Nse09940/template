package create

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
	Create(ctx context.Context, input model.CreateInput) (model.CreateResult, error)
}

type Handler struct {
	usecase Usecase
	logger  *slog.Logger
}

func New(usecase Usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := decode(req)
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	result, err := h.usecase.Create(ctx, input)
	if err != nil {
		return nil, domainerror.Status(ctx, h.logger, err)
	}
	return convert.Trip(result.Trip), nil
}

func decode(req *tripv1.CreateTripRequest) (model.CreateInput, error) {
	userID, err := convert.UUID("user_id", req.GetUserId())
	if err != nil {
		return model.CreateInput{}, err
	}
	driverID, err := convert.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return model.CreateInput{}, err
	}
	start, err := convert.Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return model.CreateInput{}, err
	}
	end, err := convert.Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return model.CreateInput{}, err
	}
	if req.Price == nil {
		return model.CreateInput{}, &trip.ValidationError{Field: "price", Message: "is required"}
	}
	input := model.CreateInput{UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end, Price: req.GetPrice()}
	if req.IdempotencyKey != nil {
		key, err := convert.UUID("idempotency_key", req.GetIdempotencyKey())
		if err != nil {
			return model.CreateInput{}, err
		}
		input.IdempotencyKey = &key
	}
	return input, nil
}
