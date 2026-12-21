package finish_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/model"
	"github.com/Nse09940/template/internal/usecase/trip/finish"
)

func TestFinish(t *testing.T) {
	t.Parallel()
	dbErr := errors.New("database failed")
	for _, tt := range []struct {
		name                                                          string
		status                                                        trip.Status
		fetchErr, updateErr, historyErr, queueErr, commitErr, wantErr error
	}{
		{name: "success", status: trip.StatusActive},
		{name: "completed", status: trip.StatusCompleted, wantErr: trip.ErrTripCompleted},
		{name: "missing", fetchErr: trip.ErrTripNotFound, wantErr: trip.ErrTripNotFound},
		{name: "repository failure", fetchErr: dbErr, wantErr: dbErr},
		{name: "concurrent finish", status: trip.StatusActive, updateErr: trip.ErrTripNotFound, wantErr: trip.ErrTripCompleted},
		{name: "update failure", status: trip.StatusActive, updateErr: dbErr, wantErr: dbErr},
		{name: "history failure", status: trip.StatusActive, historyErr: dbErr, wantErr: dbErr},
		{name: "outbox insert failure", status: trip.StatusActive, queueErr: dbErr, wantErr: dbErr},
		{name: "commit failure", status: trip.StatusActive, commitErr: dbErr, wantErr: dbErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			observer := NewMockobserver(ctrl)
			queue := NewMockeventQueue(ctrl)
			updates := NewMockpositionUpdates(ctrl)
			id := uuid.New()
			ctx := t.Context()
			txCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			committed := false
			locked := true
			lock := updates.EXPECT().Lock(ctx, id).Return(func() { locked = false }, nil)
			repo.EXPECT().GetByID(gomock.Any(), id).Return(model.Trip{ID: id, Status: tt.status}, tt.fetchErr)
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = tt.commitErr == nil
				return tt.commitErr
			}).After(lock)
			if tt.fetchErr == nil && tt.status == trip.StatusActive {
				repo.EXPECT().FinishActive(gomock.Any(), id, gomock.Any()).DoAndReturn(func(_ context.Context, _ uuid.UUID, at time.Time) (model.Trip, error) {
					return model.Trip{ID: id, Status: trip.StatusCompleted, FinishedAt: &at}, tt.updateErr
				})
				if tt.updateErr == nil {
					history := repo.EXPECT().InsertStatusHistory(txCtx, id, gomock.Any(), trip.StatusCompleted, "trip finished", gomock.Any()).Return(tt.historyErr)
					if tt.historyErr == nil {
						queue.EXPECT().EnqueueCompleted(txCtx, gomock.Cond(func(value model.Trip) bool {
							return value.ID == id && value.Status == trip.StatusCompleted && value.FinishedAt != nil
						})).DoAndReturn(func(context.Context, model.Trip) error {
							if committed || !locked {
								t.Error("event was queued outside the trip write")
							}
							return tt.queueErr
						}).After(history)
					}
				}
			}
			if tt.wantErr == nil {
				updates.EXPECT().Finish(id).Do(func(uuid.UUID) {
					if !committed || !locked {
						t.Error("closed subscriptions outside the committed trip write")
					}
				})
				observer.EXPECT().Completed(ctx)
			}
			got, err := finish.New(repo, tx, slog.New(slog.NewTextHandler(io.Discard, nil)), observer, queue, updates).Finish(ctx, id)
			if locked {
				t.Error("trip write was not released")
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error=%v want=%v", err, tt.wantErr)
			}
			if err == nil && (got.ID != id || got.Status != trip.StatusCompleted || got.FinishedAt == nil) {
				t.Fatalf("result=%+v", got)
			}
		})
	}
}
