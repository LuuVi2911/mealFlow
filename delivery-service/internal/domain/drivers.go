package domain

import (
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"
)

var (
	ErrDriverNotFound       = errors.New("driver not found")
	ErrAvailabilityConflict = errors.New("driver availability state conflict")
	ErrInvalidAvailability  = errors.New("unsupported availability status")
)

type AvailabilityStatus string

const (
	Offline   AvailabilityStatus = "OFFLINE"
	Available AvailabilityStatus = "AVAILABLE"
	Offered   AvailabilityStatus = "OFFERED"
	Busy      AvailabilityStatus = "BUSY"
)

func (s AvailabilityStatus) DriverRequested() bool { return s == Offline || s == Available }

type DriverSeed struct {
	DriverID uuid.UUID `json:"driverId"`
	ZoneID   string    `json:"zoneId"`
}

func ParseDriverFixture(reader io.Reader, routes *RouteTable) ([]DriverSeed, error) {
	var fixture struct {
		Version int          `json:"version"`
		Drivers []DriverSeed `json:"drivers"`
	}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&fixture); err != nil {
		return nil, errors.New("invalid driver fixture JSON")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing driver fixture JSON")
	}
	if fixture.Version != 1 || len(fixture.Drivers) == 0 {
		return nil, errors.New("invalid driver fixture version or drivers")
	}
	seen := make(map[uuid.UUID]bool, len(fixture.Drivers))
	for _, driver := range fixture.Drivers {
		if driver.DriverID == uuid.Nil || seen[driver.DriverID] || !routes.HasZone(driver.ZoneID) {
			return nil, errors.New("invalid driver fixture identity or zone")
		}
		seen[driver.DriverID] = true
	}
	return fixture.Drivers, nil
}

type DriverView struct {
	DriverID       uuid.UUID          `json:"driverId"`
	ZoneID         string             `json:"zoneId"`
	Status         AvailabilityStatus `json:"status"`
	Version        int64              `json:"version"`
	AvailableSince *time.Time         `json:"availableSince,omitempty"`
}
