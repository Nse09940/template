package listpositions

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/model"
)

type Usecase struct{ repository tripRepository }

func New(repository tripRepository) *Usecase { return &Usecase{repository: repository} }

func (u *Usecase) List(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]model.Position, error) {
	if filter.Limit < 0 {
		return nil, &trip.ValidationError{Field: "limit", Message: "must not be negative"}
	}
	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		return nil, &trip.ValidationError{Field: "from", Message: "must not be later than to"}
	}
	if _, err := u.repository.GetByID(ctx, tripID); err != nil {
		return nil, fmt.Errorf("get trip for route: %w", err)
	}
	positions, err := u.repository.ListPositions(ctx, tripID, filter)
	if err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	return positions, nil
}
