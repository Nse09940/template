package trip_test

import (
	"context"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/model"
)

//go:generate go run go.uber.org/mock/mockgen -source=usecases_test.go -destination=mocks_test.go -package=trip_test
type usecases interface {
	Create(ctx context.Context, input model.CreateInput) (model.CreateResult, error)
	Get(ctx context.Context, id uuid.UUID) (model.Trip, error)
	Finish(ctx context.Context, id uuid.UUID) (model.Trip, error)
	Save(ctx context.Context, position model.Position) (model.Position, error)
	List(ctx context.Context, id uuid.UUID, filter model.PositionFilter) ([]model.Position, error)
}

var _ usecases = (*Mockusecases)(nil)
