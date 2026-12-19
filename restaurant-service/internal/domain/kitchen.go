package domain

import (
	"errors"
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/google/uuid"
)

const TicketLifetime = 2 * time.Minute

var (
	ErrKitchenConflict            = errors.New("kitchen state conflict")
	ErrTicketNotFound             = errors.New("kitchen ticket not found")
	ErrKitchenIdempotencyConflict = errors.New("kitchen command idempotency conflict")
)

type KitchenItem struct {
	FoodID   uuid.UUID               `json:"foodId"`
	Name     string                  `json:"name"`
	Quantity int32                   `json:"quantity"`
	Options  []quotes.OptionSnapshot `json:"options"`
	Note     string                  `json:"note,omitempty"`
}

type KitchenRequest struct {
	RestaurantID   uuid.UUID     `json:"restaurantId"`
	Items          []KitchenItem `json:"items"`
	RestaurantNote string        `json:"restaurantNote,omitempty"`
}

func (r KitchenRequest) Valid() bool {
	if r.RestaurantID == uuid.Nil || len(r.Items) == 0 {
		return false
	}
	for _, item := range r.Items {
		if item.FoodID == uuid.Nil || item.Name == "" || item.Quantity <= 0 || item.Options == nil {
			return false
		}
	}
	return true
}

type KitchenStatus string

const (
	Pending   KitchenStatus = "PENDING"
	Accepted  KitchenStatus = "ACCEPTED"
	Preparing KitchenStatus = "PREPARING"
	Ready     KitchenStatus = "READY"
	Rejected  KitchenStatus = "REJECTED"
	Cancelled KitchenStatus = "CANCELLED"
)

type KitchenAction string

const (
	Accept           KitchenAction = "accept"
	Reject           KitchenAction = "reject"
	StartPreparation KitchenAction = "start-preparation"
	MarkReady        KitchenAction = "ready"
	ExpireTicket     KitchenAction = "expire"
	CancelTicket     KitchenAction = "cancel"
)

func (a KitchenAction) OwnerAction() bool {
	return a == Accept || a == Reject || a == StartPreparation || a == MarkReady
}

type KitchenTransition struct {
	Status         KitchenStatus
	EventType      string
	Reason         string
	PreviousStatus KitchenStatus
	PreparedLoss   bool
}

func (s KitchenStatus) Transition(action KitchenAction, reason string) (KitchenTransition, error) {
	switch action {
	case Accept:
		if s == Pending {
			return KitchenTransition{Status: Accepted, EventType: "restaurant.order-accepted"}, nil
		}
	case Reject:
		if s == Pending {
			return KitchenTransition{Status: Rejected, EventType: "restaurant.order-rejected", Reason: "OWNER_REJECTED"}, nil
		}
	case ExpireTicket:
		if s == Pending {
			return KitchenTransition{Status: Rejected, EventType: "restaurant.order-rejected", Reason: "TIMEOUT"}, nil
		}
	case StartPreparation:
		if s == Accepted {
			return KitchenTransition{Status: Preparing, EventType: "restaurant.preparation-started"}, nil
		}
	case MarkReady:
		if s == Preparing {
			return KitchenTransition{Status: Ready, EventType: "restaurant.food-ready"}, nil
		}
	case CancelTicket:
		if s == Accepted || s == Preparing || s == Ready {
			return KitchenTransition{Status: Cancelled, EventType: "restaurant.ticket-cancelled", Reason: reason, PreviousStatus: s, PreparedLoss: s == Ready}, nil
		}
	}
	return KitchenTransition{}, ErrKitchenConflict
}

type TicketView struct {
	TicketID         uuid.UUID     `json:"ticketId"`
	OrderID          uuid.UUID     `json:"orderId"`
	RestaurantID     uuid.UUID     `json:"restaurantId"`
	Status           KitchenStatus `json:"status"`
	Version          int64         `json:"version"`
	CreatedAt        time.Time     `json:"createdAt"`
	ResponseDeadline time.Time     `json:"responseDeadline"`
	Items            []KitchenItem `json:"items"`
	RestaurantNote   string        `json:"restaurantNote,omitempty"`
	Reason           string        `json:"reason,omitempty"`
	PreviousStatus   KitchenStatus `json:"previousStatus,omitempty"`
	PreparedLoss     bool          `json:"preparedLoss"`
}

type TicketPage struct {
	Orders     []TicketView `json:"orders"`
	NextCursor string       `json:"nextCursor,omitempty"`
}
