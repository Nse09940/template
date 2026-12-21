package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Nse09940/template/internal/domain/trip"
	tripv1 "github.com/Nse09940/template/internal/generated/trip/v1"
	"github.com/Nse09940/template/internal/model"
)

const required = "is required"

func UUID(field, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Message: "must be a UUID"}
	}
	return id, nil
}

func Coordinates(field string, p *tripv1.Coordinates) (model.Coordinates, error) {
	switch {
	case p == nil:
		return model.Coordinates{}, &trip.ValidationError{Field: field, Message: required}
	case p.Latitude == nil:
		return model.Coordinates{}, &trip.ValidationError{Field: field + ".latitude", Message: required}
	case p.Longitude == nil:
		return model.Coordinates{}, &trip.ValidationError{Field: field + ".longitude", Message: required}
	default:
		return model.Coordinates{Latitude: p.GetLatitude(), Longitude: p.GetLongitude()}, nil
	}
}

func ReadTime(field string, stamp *timestamppb.Timestamp) (*time.Time, error) {
	if stamp == nil {
		return nil, nil
	}
	if err := stamp.CheckValid(); err != nil {
		return nil, &trip.ValidationError{Field: field, Message: "must be a valid timestamp"}
	}
	at := stamp.AsTime()
	return &at, nil
}

func Trip(value model.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     writeCoordinates(value.StartPoint),
		EndPoint:       writeCoordinates(value.EndPoint),
		Price:          value.Price,
		Status:         tripStatus(value.Status),
		StartedAt:      timestamppb.New(value.StartedAt),
		FinishedAt:     writeOptionalTime(value.FinishedAt),
		LastPositionAt: writeOptionalTime(value.LastPositionAt),
	}
}

func Position(value model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripID.String(),
		Coordinates: writeCoordinates(value.Coordinates),
		RecordedAt:  timestamppb.New(value.RecordedAt),
	}
}

func writeCoordinates(p model.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: proto.Float64(p.Latitude), Longitude: proto.Float64(p.Longitude)}
}

func writeOptionalTime(at *time.Time) *timestamppb.Timestamp {
	if at == nil {
		return nil
	}
	return timestamppb.New(*at)
}

func tripStatus(s trip.Status) tripv1.TripStatus {
	switch s {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}
