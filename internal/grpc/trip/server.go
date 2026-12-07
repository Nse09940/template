package trip

import (
	"context"
	"log/slog"

	"google.golang.org/grpc"

	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/grpc/trip/addposition"
	"github.com/Nse09940/template/internal/grpc/trip/create"
	"github.com/Nse09940/template/internal/grpc/trip/finish"
	"github.com/Nse09940/template/internal/grpc/trip/get"
	"github.com/Nse09940/template/internal/grpc/trip/listpositions"
	"github.com/Nse09940/template/internal/grpc/trip/watchpositions"
)

type Server struct {
	tripv1.UnimplementedTripServiceServer
	create *create.Handler
	get    *get.Handler
	finish *finish.Handler
	add    *addposition.Handler
	list   *listpositions.Handler
	watch  *watchpositions.Handler
}

func New(
	logger *slog.Logger,
	createTrip create.Usecase,
	getTrip get.Usecase,
	finishTrip finish.Usecase,
	addPosition addposition.Usecase,
	listPositions listpositions.Usecase,
	watch *watchpositions.Handler,
) *Server {
	return &Server{
		create: create.New(createTrip, logger),
		get:    get.New(getTrip, logger),
		finish: finish.New(finishTrip, logger),
		add:    addposition.New(addPosition, logger),
		list:   listpositions.New(listPositions, logger),
		watch:  watch,
	}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.add.AddPosition(ctx, req)
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.list.ListPositions(ctx, req)
}

func (s *Server) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.watch.WatchTripPositions(req, stream)
}
