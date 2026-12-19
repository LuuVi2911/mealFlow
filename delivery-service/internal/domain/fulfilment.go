package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrDeliveryNotFound     = errors.New("delivery not found")
	ErrDeliveryConflict     = errors.New("delivery state conflict")
	ErrInvalidFailureReason = errors.New("invalid failure reason")
	ErrDetailsUnavailable   = errors.New("delivery details unavailable")
)

const DefaultStallTarget = 5 * time.Minute

type PickupGrant struct {
	DeliveryID   uuid.UUID `json:"deliveryId"`
	AssignmentID uuid.UUID `json:"assignmentId"`
}

type DeliveryProgress struct {
	DeliveryID      uuid.UUID `json:"deliveryId"`
	DriverID        uuid.UUID `json:"driverId"`
	AssignmentID    uuid.UUID `json:"assignmentId"`
	DeliveryVersion int64     `json:"deliveryVersion"`
}

type DeliveryView struct {
	DeliveryID       uuid.UUID `json:"deliveryId"`
	OrderID          uuid.UUID `json:"orderId"`
	AssignmentID     uuid.UUID `json:"assignmentId"`
	DriverID         uuid.UUID `json:"driverId"`
	Status           string    `json:"status"`
	Version          int64     `json:"version"`
	PickupID         string    `json:"pickupId,omitempty"`
	PickupZone       string    `json:"pickupZone,omitempty"`
	DestinationZone  string    `json:"destinationZone,omitempty"`
	DestinationID    string    `json:"destinationId,omitempty"`
	Instructions     string    `json:"instructions,omitempty"`
	PickupAuthorized bool      `json:"pickupAuthorized"`
}

func FailureReasonValid(reason string) bool {
	if len(reason) == 0 || len(reason) > 64 || reason == "NO_DRIVER" || reason[0] < 'A' || reason[0] > 'Z' {
		return false
	}
	for _, c := range reason {
		if !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

func FulfilmentTransition(status, action string, authorized bool) (string, string, error) {
	switch action {
	case "pickup":
		if status == "DRIVER_ASSIGNED" && authorized {
			return "PICKED_UP", "delivery.order-picked-up", nil
		}
	case "start":
		if status == "PICKED_UP" {
			return "DELIVERING", "delivery.started", nil
		}
	case "complete":
		if status == "DELIVERING" {
			return "DELIVERED", "delivery.completed", nil
		}
	case "fail":
		if status == "DRIVER_ASSIGNED" || status == "PICKED_UP" || status == "DELIVERING" {
			return "FAILED", "delivery.failed", nil
		}
	}
	return "", "", ErrDeliveryConflict
}
