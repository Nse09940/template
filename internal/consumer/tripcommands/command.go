package tripcommands

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Nse09940/template/internal/model"
)

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type command struct {
	CommandID uuid.UUID    `json:"command_id"`
	UserID    uuid.UUID    `json:"user_id"`
	DriverID  uuid.UUID    `json:"driver_id"`
	Start     *coordinates `json:"start_point"`
	End       *coordinates `json:"end_point"`
	Price     *int64       `json:"price"`
	IssuedAt  *time.Time   `json:"issued_at"`
}

func (c *command) input(key []byte) (model.CreateInput, error) {
	switch {
	case c.CommandID == uuid.Nil:
		return model.CreateInput{}, errors.New("command_id must be a non-empty UUID")
	case c.DriverID == uuid.Nil || string(key) != c.DriverID.String():
		return model.CreateInput{}, errors.New("record key must be the canonical driver_id UUID")
	case c.Price == nil:
		return model.CreateInput{}, errors.New("price is required")
	case c.IssuedAt == nil:
		return model.CreateInput{}, errors.New("issued_at is required")
	}
	if _, offset := c.IssuedAt.Zone(); offset != 0 {
		return model.CreateInput{}, errors.New("issued_at must be in UTC")
	}
	start, err := c.Start.read("start_point")
	if err != nil {
		return model.CreateInput{}, err
	}
	end, err := c.End.read("end_point")
	if err != nil {
		return model.CreateInput{}, err
	}
	return model.CreateInput{UserID: c.UserID, DriverID: c.DriverID, StartPoint: start, EndPoint: end, Price: *c.Price}, nil
}

func (p *coordinates) read(field string) (model.Coordinates, error) {
	if p == nil || p.Latitude == nil || p.Longitude == nil {
		return model.Coordinates{}, fmt.Errorf("%s must contain latitude and longitude", field)
	}
	return model.Coordinates{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}

func readCommand(body []byte) (*command, error) {
	var value *command
	if err := json.Unmarshal(body, &value); err != nil {
		return nil, fmt.Errorf("decode trip command: %w", err)
	}
	if value == nil {
		return nil, errors.New("trip command must be a JSON object")
	}
	return value, nil
}
