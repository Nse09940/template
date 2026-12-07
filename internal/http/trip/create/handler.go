package create

import (
	"log/slog"
	"net/http"

	"github.com/Nse09940/template/internal/domain/trip"
	"github.com/Nse09940/template/internal/generated"
	"github.com/Nse09940/template/internal/http/respond"
	"github.com/Nse09940/template/internal/http/trip/convert"
	"github.com/Nse09940/template/internal/http/trip/request"
	"github.com/Nse09940/template/internal/model"
)

type Handler struct {
	usecase  usecase
	response respond.Writer
}

func New(u usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: u, response: respond.Writer{Logger: logger}}
}

func (h *Handler) CreateTrip(
	w http.ResponseWriter,
	r *http.Request,
	params api.CreateTripParams,
) {
	var body api.TripData
	if err := request.Decode(w, r, &body,
		[]string{"user_id", "driver_id", "start_point", "end_point", "price"}, "start_point", "end_point"); err != nil {
		h.response.Error(w, r, &trip.ValidationError{Message: err.Error()})
		return
	}

	result, err := h.usecase.Create(r.Context(), model.CreateInput{
		UserID:         body.UserId,
		DriverID:       body.DriverId,
		IdempotencyKey: params.IdempotencyKey,
		StartPoint:     model.Coordinates(body.StartPoint),
		EndPoint:       model.Coordinates(body.EndPoint),
		Price:          body.Price,
	})
	if err != nil {
		h.response.Error(w, r, err)
		return
	}

	status := http.StatusCreated
	if result.Replayed {
		status = http.StatusOK
	} else {
		w.Header().Set("Location", "/api/v1/trips/"+result.Trip.ID.String())
	}
	h.response.JSON(w, r, status, convert.Trip(result.Trip))
}
