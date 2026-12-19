// Package delivery defines the private Order-to-Delivery details contract.
package delivery

import "github.com/google/uuid"

type Details struct {
	OrderID       uuid.UUID `json:"orderId"`
	DeliveryRef   uuid.UUID `json:"deliveryRef"`
	DestinationID string    `json:"destinationId"`
	Instructions  string    `json:"instructions"`
}
