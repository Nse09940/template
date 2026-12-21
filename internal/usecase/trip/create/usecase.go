package create

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/model"
)

const idempotencyKeyTTL = 24 * time.Hour

type Usecase struct {
	repository tripRepository
	txManager  txManager
	logger     *slog.Logger
	observer   observer
	now        func() time.Time
}

func New(repository tripRepository, tx txManager, logger *slog.Logger, observer observer) *Usecase {
	return &Usecase{repository: repository, txManager: tx, logger: logger, observer: observer, now: time.Now}
}

func (s *Usecase) Create(ctx context.Context, input model.CreateInput) (model.CreateResult, error) {
	created := s.newTrip(input)
	now := created.StartedAt
	if err := created.Validate(); err != nil {
		return model.CreateResult{}, err
	}
	var result model.CreateResult

	var requestHash []byte
	if input.IdempotencyKey != nil {
		encoded, err := json.Marshal(struct {
			UserID     uuid.UUID         `json:"user_id"`
			DriverID   uuid.UUID         `json:"driver_id"`
			StartPoint model.Coordinates `json:"start_point"`
			EndPoint   model.Coordinates `json:"end_point"`
			Price      int64             `json:"price"`
		}{
			UserID:     input.UserID,
			DriverID:   input.DriverID,
			StartPoint: input.StartPoint,
			EndPoint:   input.EndPoint,
			Price:      input.Price,
		})
		if err != nil {
			return model.CreateResult{}, fmt.Errorf("encode create trip idempotency payload: %w", err)
		}
		sum := sha256.Sum256(encoded)
		requestHash = sum[:]
	}

	err := s.txManager.Do(ctx, func(txCtx context.Context) error {
		if input.IdempotencyKey != nil {
			if err := s.repository.DeleteExpiredCreateIdempotency(
				txCtx,
				now,
			); err != nil {
				return fmt.Errorf("delete expired create idempotency keys: %w", err)
			}

			reserved, err := s.repository.TryReserveCreateIdempotency(
				txCtx,
				*input.IdempotencyKey,
				requestHash,
				created.ID,
				now,
				now.Add(idempotencyKeyTTL),
			)
			if err != nil {
				return fmt.Errorf("reserve create idempotency key: %w", err)
			}
			if !reserved {
				stored, err := s.repository.GetCreateIdempotency(txCtx, *input.IdempotencyKey)
				if err != nil {
					return fmt.Errorf("get create idempotency key: %w", err)
				}
				if !bytes.Equal(stored.RequestHash, requestHash) {
					return trip.ErrIdempotencyConflict
				}

				existing, err := s.repository.GetByID(txCtx, stored.TripID)
				if err != nil {
					return fmt.Errorf("get idempotent trip: %w", err)
				}
				result = model.CreateResult{Trip: existing, Replayed: true}
				return nil
			}
		}

		if err := s.insertTrip(txCtx, created); err != nil {
			return err
		}
		result = model.CreateResult{Trip: created}
		return nil
	})
	if err != nil {
		return model.CreateResult{}, fmt.Errorf("create trip transaction: %w", err)
	}

	if !result.Replayed {
		s.reportCreated(ctx, result.Trip.ID)
	}
	return result, nil
}

// CreateCommand creates a trip once per command ID. The return value reports a duplicate.
func (s *Usecase) CreateCommand(ctx context.Context, commandID uuid.UUID, input model.CreateInput) (bool, error) {
	if commandID == uuid.Nil {
		return false, &trip.ValidationError{Field: "command_id", Message: "must be a non-empty UUID"}
	}
	created := s.newTrip(input)
	var duplicate bool
	err := s.txManager.Do(ctx, func(txCtx context.Context) error {
		reserved, err := s.repository.ReserveCommand(txCtx, commandID, created.ID)
		if err != nil {
			return fmt.Errorf("reserve command ID: %w", err)
		}
		duplicate = !reserved
		if duplicate {
			return nil
		}
		if err := created.Validate(); err != nil {
			return err
		}
		return s.insertTrip(txCtx, created)
	})
	if err != nil {
		return false, fmt.Errorf("create trip from command transaction: %w", err)
	}
	if !duplicate {
		s.reportCreated(ctx, created.ID)
	}
	return duplicate, nil
}

func (s *Usecase) newTrip(input model.CreateInput) model.Trip {
	return model.Trip{
		ID:         uuid.New(),
		UserID:     input.UserID,
		DriverID:   input.DriverID,
		StartPoint: input.StartPoint,
		EndPoint:   input.EndPoint,
		Price:      input.Price,
		Status:     trip.StatusActive,
		StartedAt:  s.now().UTC().Truncate(time.Microsecond),
	}
}

func (s *Usecase) insertTrip(ctx context.Context, created model.Trip) error {
	if err := s.repository.Insert(ctx, created); err != nil {
		return fmt.Errorf("insert trip: %w", err)
	}
	if err := s.repository.InsertStatusHistory(ctx, created.ID, nil, trip.StatusActive, "trip created", created.StartedAt); err != nil {
		return fmt.Errorf("insert initial status history: %w", err)
	}
	return nil
}

func (s *Usecase) reportCreated(ctx context.Context, id uuid.UUID) {
	s.observer.Created(ctx)
	s.logger.InfoContext(ctx, "trip created", "trip_id", id)
}
