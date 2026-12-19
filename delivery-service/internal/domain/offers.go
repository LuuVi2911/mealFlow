package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

const OfferLifetime = 30 * time.Second

type OfferCreated struct {
	OfferID         uuid.UUID `json:"offerId"`
	DriverID        uuid.UUID `json:"driverId"`
	PickupZone      string    `json:"pickupZone"`
	DestinationZone string    `json:"destinationZone"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

var (
	ErrOfferNotFound   = errors.New("offer not found")
	ErrOfferConflict   = errors.New("offer is no longer actionable")
	ErrCommandConflict = errors.New("idempotency key conflict")
)

type OfferDecision struct {
	OfferID      uuid.UUID  `json:"offerId"`
	Status       string     `json:"status"`
	AssignmentID *uuid.UUID `json:"assignmentId,omitempty"`
	DeliveryID   uuid.UUID  `json:"deliveryId"`
}

type DriverAssigned struct {
	DeliveryID   uuid.UUID `json:"deliveryId"`
	DriverID     uuid.UUID `json:"driverId"`
	AssignmentID uuid.UUID `json:"assignmentId"`
}

type DeliveryFailed struct {
	DeliveryID     uuid.UUID  `json:"deliveryId"`
	AssignmentID   *uuid.UUID `json:"assignmentId,omitempty"`
	Stage          string     `json:"stage"`
	Reason         string     `json:"reason"`
	PickupOccurred bool       `json:"pickupOccurred"`
}
