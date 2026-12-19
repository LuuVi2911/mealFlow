package domain

import (
	"github.com/google/uuid"
	"time"
)

const DispatchLifetime = 5 * time.Minute

type DeliveryRequest struct {
	PickupID        string    `json:"pickupId"`
	PickupZone      string    `json:"pickupZone"`
	DestinationZone string    `json:"destinationZone"`
	RouteVersion    int64     `json:"routeVersion"`
	DeliveryRef     uuid.UUID `json:"deliveryRef"`
}

func (r DeliveryRequest) Valid() bool {
	return r.PickupID != "" && r.PickupZone != "" && r.DestinationZone != "" && r.RouteVersion > 0 && r.DeliveryRef != uuid.Nil
}
