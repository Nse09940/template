package convert

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Nse09940/template/internal/domain/trip"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/model"
)

func TestTimeConversion(t *testing.T) {
	t.Parallel()
	for _, at := range []time.Time{{}, time.Unix(0, 0).UTC(), time.Date(2026, 8, 24, 12, 0, 0, 10, time.UTC)} {
		wire := Trip(model.Trip{StartedAt: at, FinishedAt: &at})
		roundTrip, err := ReadTime("finished_at", wire.GetFinishedAt())
		if err != nil || roundTrip == nil || !roundTrip.Equal(at) || !wire.GetStartedAt().AsTime().Equal(at) {
			t.Fatalf("round-trip time = %v, %v, want %v", roundTrip, err, at)
		}
		if wire.GetLastPositionAt() != nil {
			t.Fatal("absent time was set")
		}
	}
	if at, err := ReadTime("recorded_at", nil); at != nil || err != nil {
		t.Fatalf("nil timestamp = %v, %v", at, err)
	}
	var validation *trip.ValidationError
	if _, err := ReadTime("recorded_at", &timestamppb.Timestamp{Nanos: -1}); !errors.As(err, &validation) {
		t.Fatalf("invalid timestamp = %v", err)
	}
}

func TestCoordinatesConversion(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	value := model.Position{TripID: id, Coordinates: model.Coordinates{Latitude: 0, Longitude: -30}}
	wire := Position(value)
	coords, err := Coordinates("coordinates", wire.GetCoordinates())
	if err != nil || coords != value.Coordinates || wire.GetTripId() != id.String() {
		t.Fatalf("round-trip position = %+v, %v", coords, err)
	}
	for _, missing := range []*tripv1.Coordinates{nil, {Latitude: proto.Float64(0)}, {Longitude: proto.Float64(0)}} {
		var validation *trip.ValidationError
		if _, err := Coordinates("coordinates", missing); !errors.As(err, &validation) {
			t.Fatalf("missing coordinate = %v", err)
		}
	}
}

func TestUUIDConversion(t *testing.T) {
	t.Parallel()
	id, err := UUID("trip_id", uuid.Nil.String())
	if id != uuid.Nil || err != nil {
		t.Fatalf("zero UUID = %s, %v", id, err)
	}
	var validation *trip.ValidationError
	if _, err := UUID("trip_id", "not-a-uuid"); !errors.As(err, &validation) {
		t.Fatalf("invalid UUID = %v", err)
	}
}
