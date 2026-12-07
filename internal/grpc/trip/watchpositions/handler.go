package watchpositions

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/grpc/trip/convert"
	"github.com/Nse09940/template/internal/grpc/trip/domainerror"
	"github.com/Nse09940/template/internal/usecase/trip/positionstream"
)

type Handler struct {
	hub          *positionstream.Hub
	drainTimeout time.Duration
	logger       *slog.Logger
}

func New(hub *positionstream.Hub, drainTimeout time.Duration, logger *slog.Logger) *Handler {
	return &Handler{hub: hub, drainTimeout: drainTimeout, logger: logger}
}

func (h *Handler) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	ctx := stream.Context()
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return domainerror.Status(ctx, h.logger, err)
	}
	sub, err := h.hub.Subscribe(ctx, id)
	if err != nil {
		switch {
		case errors.Is(err, positionstream.ErrShutdown), errors.Is(err, positionstream.ErrSlowSubscriber):
			return stopped(err)
		case ctx.Err() != nil:
			return stopped(ctx.Err())
		default:
			return domainerror.Status(ctx, h.logger, err)
		}
	}
	defer sub.Close()
	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	// Send can block on HTTP/2 flow control. Returning from the RPC closes its
	// transport context and unblocks the sender even if the client stopped reading.
	sent := make(chan error, 1)
	go func() { sent <- send(ctx, stream, sub) }()
	select {
	case err := <-sent:
		if cause := sub.Cause(); cause != nil && !errors.Is(cause, positionstream.ErrFinished) {
			return stopped(cause)
		}
		return err
	case <-sub.Done():
		if cause := sub.Cause(); !errors.Is(cause, positionstream.ErrFinished) {
			return stopped(cause)
		}
		return h.drain(ctx, sent)
	}
}

func send(ctx context.Context, stream tripv1.TripService_WatchTripPositionsServer, sub *positionstream.Subscription) error {
	for point := range sub.Positions() {
		if ctx.Err() != nil {
			return stopped(ctx.Err())
		}
		if cause := sub.Cause(); cause != nil && !errors.Is(cause, positionstream.ErrFinished) {
			return nil
		}
		if err := stream.Send(convert.Position(point)); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) drain(ctx context.Context, sent <-chan error) error {
	timer := time.NewTimer(h.drainTimeout)
	defer timer.Stop()
	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		return stopped(ctx.Err())
	case <-h.hub.Done():
		return stopped(positionstream.ErrShutdown)
	case <-timer.C:
		return stopped(positionstream.ErrSlowSubscriber)
	}
}

func stopped(cause error) error {
	switch {
	case errors.Is(cause, positionstream.ErrSlowSubscriber):
		return status.Error(codes.ResourceExhausted, "client could not keep up with position updates")
	case errors.Is(cause, positionstream.ErrShutdown):
		return status.Error(codes.Unavailable, cause.Error())
	default:
		return status.FromContextError(cause).Err()
	}
}
