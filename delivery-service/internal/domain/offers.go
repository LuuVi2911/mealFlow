package domain

import (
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
