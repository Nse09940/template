package domainerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Nse09940/template/internal/domain/trip"
)

func Status(ctx context.Context, logger *slog.Logger, err error) error {
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, trip.ErrTripNotFound.Error())
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, trip.ErrTripCompleted.Error())
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, trip.ErrDriverBusy.Error())
	case errors.Is(err, trip.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, trip.ErrIdempotencyConflict.Error())
	default:
		logger.ErrorContext(ctx, "gRPC trip operation failed", "error", err)
		return status.Error(codes.Internal, "an internal error occurred")
	}
}
