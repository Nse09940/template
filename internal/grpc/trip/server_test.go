package trip_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Nse09940/template/internal/domain/trip"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	rpctrip "github.com/Nse09940/template/internal/grpc/trip"
	"github.com/Nse09940/template/internal/model"
)

func TestTripRPCs(t *testing.T) {
	t.Parallel()
	id, user, driver, key := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	point := &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(30)}
	value := model.Trip{ID: id, UserID: user, DriverID: driver, Status: trip.StatusActive, StartedAt: at}
	position := model.Position{ID: 2, TripID: id, Coordinates: model.Coordinates{Longitude: 30}, RecordedAt: at}

	type rpcCall func(context.Context, *rpctrip.Server, *Mockusecases, error) (proto.Message, error)
	methods := map[string]rpcCall{
		"CreateTrip": func(ctx context.Context, s *rpctrip.Server, u *Mockusecases, err error) (proto.Message, error) {
			u.EXPECT().Create(ctx, model.CreateInput{
				UserID: user, DriverID: driver, IdempotencyKey: &key,
				StartPoint: position.Coordinates, EndPoint: position.Coordinates, Price: 0,
			}).
				Return(model.CreateResult{Trip: value}, err)
			return s.CreateTrip(ctx, &tripv1.CreateTripRequest{
				UserId: user.String(), DriverId: driver.String(),
				StartPoint: point, EndPoint: point, Price: proto.Int64(0), IdempotencyKey: proto.String(key.String()),
			})
		},
		"GetTrip": func(ctx context.Context, s *rpctrip.Server, u *Mockusecases, err error) (proto.Message, error) {
			u.EXPECT().Get(ctx, id).Return(value, err)
			return s.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
		},
		"FinishTrip": func(ctx context.Context, s *rpctrip.Server, u *Mockusecases, err error) (proto.Message, error) {
			finished := value
			finished.Status, finished.FinishedAt = trip.StatusCompleted, &at
			u.EXPECT().Finish(ctx, id).Return(finished, err)
			return s.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
		},
		"AddPosition": func(ctx context.Context, s *rpctrip.Server, u *Mockusecases, err error) (proto.Message, error) {
			input := position
			input.ID = 0
			u.EXPECT().Save(ctx, input).Return(position, err)
			return s.AddPosition(ctx, &tripv1.AddPositionRequest{
				TripId:      id.String(),
				Coordinates: point, RecordedAt: timestamppb.New(at),
			})
		},
		"ListPositions": func(ctx context.Context, s *rpctrip.Server, u *Mockusecases, err error) (proto.Message, error) {
			u.EXPECT().List(ctx, id, model.PositionFilter{From: &at, To: &at, Limit: 1}).Return([]model.Position{position}, err)
			return s.ListPositions(ctx, &tripv1.ListPositionsRequest{
				TripId: id.String(), From: timestamppb.New(at),
				To: timestamppb.New(at), Limit: 1,
			})
		},
	}
	for name, call := range methods {
		for _, test := range []struct {
			code codes.Code
			err  error
		}{
			{codes.OK, nil},
			{codes.InvalidArgument, &trip.ValidationError{Field: "some_field", Message: "is invalid"}},
			{codes.NotFound, trip.ErrTripNotFound},
			{codes.FailedPrecondition, trip.ErrTripCompleted},
			{codes.AlreadyExists, trip.ErrDriverBusy},
			{codes.Internal, errors.New("private database detail")},
		} {
			t.Run(name+"/"+test.code.String(), func(t *testing.T) {
				t.Parallel()
				u := NewMockusecases(gomock.NewController(t))
				s := rpctrip.New(slog.New(slog.DiscardHandler), u, u, u, u, u, nil)
				var domainErr error
				if test.err != nil {
					domainErr = fmt.Errorf("wrapped: %w", test.err)
				}
				got, err := call(t.Context(), s, u, domainErr)
				if status.Code(err) != test.code || (err != nil && strings.Contains(err.Error(), "private")) {
					t.Fatalf("got %v, want %s without internal details", err, test.code)
				}
				if test.code == codes.OK {
					assertReply(t, got, id, at)
				}
			})
		}
	}
}

func assertReply(t *testing.T, msg proto.Message, id uuid.UUID, at time.Time) {
	t.Helper()
	switch got := msg.(type) {
	case *tripv1.Trip:
		if got.GetId() != id.String() || !got.GetStartedAt().AsTime().Equal(at) || got.GetStatus() == tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
			t.Fatalf("bad trip payload: %v", got)
		}
	case *tripv1.Position:
		if got.GetId() != 2 || got.GetTripId() != id.String() || !got.GetRecordedAt().AsTime().Equal(at) {
			t.Fatalf("bad position payload: %v", got)
		}
	case *tripv1.ListPositionsResponse:
		if len(got.GetPositions()) != 1 {
			t.Fatalf("bad list payload: %v", got)
		}
		assertReply(t, got.GetPositions()[0], id, at)
	default:
		t.Fatalf("unexpected payload type %T", msg)
	}
}

func TestRPCRejectsMissingInputs(t *testing.T) {
	t.Parallel()
	u := NewMockusecases(gomock.NewController(t))
	s := rpctrip.New(slog.New(slog.DiscardHandler), u, u, u, u, u, nil)
	ctx := t.Context()
	_, create := s.CreateTrip(ctx, nil)
	_, get := s.GetTrip(ctx, nil)
	_, finish := s.FinishTrip(ctx, nil)
	_, add := s.AddPosition(ctx, nil)
	_, list := s.ListPositions(ctx, nil)
	for _, err := range []error{create, get, finish, add, list} {
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got %v, want InvalidArgument", err)
		}
	}
}
