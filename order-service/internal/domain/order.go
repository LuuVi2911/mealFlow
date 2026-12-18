// Package domain defines the order aggregate and its legal state transitions.
package domain

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
)

const DraftLifetime = 5 * time.Minute

type Status string

const (
	Draft              Status = "DRAFT"
	PaymentPending     Status = "PAYMENT_PENDING"
	RestaurantPending  Status = "RESTAURANT_PENDING"
	Confirmed          Status = "CONFIRMED"
	ReadyForPickup     Status = "READY_FOR_PICKUP"
	PickedUp           Status = "PICKED_UP"
	Delivering         Status = "DELIVERING"
	Delivered          Status = "DELIVERED"
	Expired            Status = "EXPIRED"
	Cancelled          Status = "CANCELLED"
	PaymentFailed      Status = "PAYMENT_FAILED"
	RestaurantRejected Status = "RESTAURANT_REJECTED"
	DeliveryFailed     Status = "DELIVERY_FAILED"
)

func (s Status) Terminal() bool {
	switch s {
	case Delivered, Expired, Cancelled, PaymentFailed, RestaurantRejected, DeliveryFailed:
		return true
	default:
		return false
	}
}

type KitchenStatus string

const (
	KitchenPending   KitchenStatus = "PENDING"
	KitchenAccepted  KitchenStatus = "ACCEPTED"
	KitchenPreparing KitchenStatus = "PREPARING"
	KitchenReady     KitchenStatus = "READY"
	KitchenRejected  KitchenStatus = "REJECTED"
	KitchenCancelled KitchenStatus = "CANCELLED"
)

type DeliveryStatus string

const (
	WaitingForDriver       DeliveryStatus = "WAITING_FOR_DRIVER"
	DeliveryDriverAssigned DeliveryStatus = "DRIVER_ASSIGNED"
	DeliveryPickedUp       DeliveryStatus = "PICKED_UP"
	DeliveryDelivering     DeliveryStatus = "DELIVERING"
	DeliveryDelivered      DeliveryStatus = "DELIVERED"
	DeliveryStatusFailed   DeliveryStatus = "FAILED"
)

type State struct {
	ID                         uuid.UUID
	CustomerID                 uuid.UUID
	RestaurantID               uuid.UUID
	CorrelationID              string
	Status                     Status
	Version                    int64
	CreatedAt                  time.Time
	ExpiresAt                  time.Time
	PaymentAttemptID           uuid.UUID
	TicketID                   uuid.UUID
	DeliveryID                 uuid.UUID
	AssignmentID               uuid.UUID
	KitchenStatus              KitchenStatus
	DeliveryStatus             DeliveryStatus
	KitchenCancellationPending bool
	ReviewRequired             bool
}

type DraftIdentity struct {
	ID            uuid.UUID
	CustomerID    uuid.UUID
	RestaurantID  uuid.UUID
	CorrelationID string
}

var (
	ErrInvalidTransition  = errors.New("invalid order transition")
	ErrMissingPredecessor = errors.New("order event missing predecessor")
)

func NewDraft(identity DraftIdentity, at time.Time) (State, error) {
	if identity.ID == uuid.Nil || identity.CustomerID == uuid.Nil || identity.CorrelationID == "" || at.IsZero() {
		return State{}, errors.New("invalid draft identity or creation time")
	}
	at = at.UTC()
	return State{
		ID: identity.ID, CustomerID: identity.CustomerID, RestaurantID: identity.RestaurantID,
		CorrelationID: identity.CorrelationID, Status: Draft, Version: 1,
		CreatedAt: at, ExpiresAt: at.Add(DraftLifetime),
	}, nil
}

type Trigger string

const (
	Expire                 Trigger = "expire"
	Cancel                 Trigger = "cancel"
	Checkout               Trigger = "checkout"
	PaymentAuthorized      Trigger = "payment.authorized"
	PaymentDeclined        Trigger = "payment.failed"
	RestaurantRejectedFact Trigger = "restaurant.order-rejected"
	RestaurantAccepted     Trigger = "restaurant.order-accepted"
	PreparationStarted     Trigger = "restaurant.preparation-started"
	FoodReady              Trigger = "restaurant.food-ready"
	DriverAssigned         Trigger = "delivery.driver-assigned"
	PickedUpFact           Trigger = "delivery.order-picked-up"
	DeliveryStarted        Trigger = "delivery.started"
	DeliveryCompleted      Trigger = "delivery.completed"
	DeliveryFailedFact     Trigger = "delivery.failed"
	TicketCancelled        Trigger = "restaurant.ticket-cancelled"
)

type EventType string

const (
	DraftExpired                 EventType = "order.draft-expired"
	OrderCancelled               EventType = "order.cancelled"
	PaymentRequested             EventType = "order.payment-requested"
	RestaurantRequested          EventType = "order.restaurant-requested"
	DeliveryRequested            EventType = "order.delivery-requested"
	PickupAuthorized             EventType = "order.pickup-authorized"
	KitchenCancellationRequested EventType = "order.kitchen-cancellation-requested"
	ProgressUpdated              EventType = "order.progress-updated"
	OrderDelivered               EventType = "order.delivered"
)

type Transition struct {
	Kind             Trigger
	At               time.Time
	CauseEventID     string
	PaymentAttemptID uuid.UUID
	TicketID         uuid.UUID
	DeliveryID       uuid.UUID
	AssignmentID     uuid.UUID
	Reason           string
	PickupOccurred   bool
}

// Result is a pure state-machine decision. The application persists its
// history, pickup grant and versioned outbound events in the same transaction.
type Result struct {
	State   State
	Changed bool
	Events  []EventType
}

func (s Result) HasEvent(kind EventType) bool {
	for _, event := range s.Events {
		if event == kind {
			return true
		}
	}
	return false
}

// Apply evaluates a command or workflow fact against the current locked
// aggregate. At is the database wall clock after the row lock is acquired.
func Apply(current State, input Transition) (Result, error) {
	unchanged := Result{State: current, Events: []EventType{}}
	if input.At.IsZero() || current.Version < 1 || current.Version == math.MaxInt64 {
		return unchanged, fmt.Errorf("%w: invalid clock or version", ErrInvalidTransition)
	}
	if current.Status.Terminal() {
		switch {
		case input.Kind == TicketCancelled && current.Status == DeliveryFailed && current.KitchenCancellationPending:
			if !matches(current.TicketID, input.TicketID) {
				return unchanged, fmt.Errorf("%w: ticket identity", ErrInvalidTransition)
			}
			next := current
			next.KitchenStatus = KitchenCancelled
			next.KitchenCancellationPending = false
			return change(next), nil
		case input.Kind == Checkout || input.Kind == Cancel:
			return unchanged, fmt.Errorf("%w: terminal order", ErrInvalidTransition)
		default:
			// Late workflow facts are retained for audit by the consumer without reopening the order.
			return unchanged, nil
		}
	}

	next := current
	switch input.Kind {
	case Expire, Cancel, Checkout:
		if current.Status == Draft && !input.At.Before(current.ExpiresAt) {
			next.Status = Expired
			return change(next, DraftExpired), nil
		}
		switch input.Kind {
		case Cancel:
			if current.Status == Draft || current.Status == PaymentPending {
				next.Status = Cancelled
				return change(next, OrderCancelled), nil
			}
		case Checkout:
			if current.Status == Draft && input.PaymentAttemptID != uuid.Nil {
				next.Status = PaymentPending
				next.PaymentAttemptID = input.PaymentAttemptID
				return change(next, PaymentRequested), nil
			}
		}

	case PaymentAuthorized, PaymentDeclined:
		if current.Status == Draft {
			return missing(unchanged, input.Kind)
		}
		if !matches(current.PaymentAttemptID, input.PaymentAttemptID) {
			return invalid(unchanged, input.Kind)
		}
		if current.Status != PaymentPending {
			if input.Kind == PaymentAuthorized {
				return unchanged, nil
			}
			return invalid(unchanged, input.Kind)
		}
		if input.Kind == PaymentDeclined {
			next.Status = PaymentFailed
			return change(next), nil
		}
		next.Status = RestaurantPending
		next.KitchenStatus = KitchenPending
		return change(next, RestaurantRequested), nil

	case RestaurantAccepted, RestaurantRejectedFact:
		if current.Status == Draft || current.Status == PaymentPending {
			return missing(unchanged, input.Kind)
		}
		if input.TicketID == uuid.Nil || (current.TicketID != uuid.Nil && current.TicketID != input.TicketID) {
			return invalid(unchanged, input.Kind)
		}
		if current.Status != RestaurantPending {
			if input.Kind == RestaurantAccepted && matches(current.TicketID, input.TicketID) {
				return unchanged, nil
			}
			return invalid(unchanged, input.Kind)
		}
		next.TicketID = input.TicketID
		if input.Kind == RestaurantRejectedFact {
			next.Status = RestaurantRejected
			next.KitchenStatus = KitchenRejected
			return change(next), nil
		}
		next.Status = Confirmed
		next.KitchenStatus = KitchenAccepted
		next.DeliveryStatus = WaitingForDriver
		return change(next, DeliveryRequested), nil

	case PreparationStarted, FoodReady:
		if beforeConfirmation(current.Status) {
			return missing(unchanged, input.Kind)
		}
		if !matches(current.TicketID, input.TicketID) {
			return invalid(unchanged, input.Kind)
		}
		if current.KitchenStatus == KitchenReady || (input.Kind == PreparationStarted && current.KitchenStatus == KitchenPreparing) {
			return unchanged, nil
		}
		if current.Status != Confirmed {
			return invalid(unchanged, input.Kind)
		}
		if input.Kind == PreparationStarted && current.KitchenStatus == KitchenAccepted {
			next.KitchenStatus = KitchenPreparing
			return change(next), nil
		}
		if input.Kind == FoodReady && current.KitchenStatus == KitchenPreparing {
			next.KitchenStatus = KitchenReady
			return join(next), nil
		}
		return missing(unchanged, input.Kind)

	case DriverAssigned:
		if beforeConfirmation(current.Status) {
			return missing(unchanged, input.Kind)
		}
		if input.DeliveryID == uuid.Nil || input.AssignmentID == uuid.Nil ||
			(current.DeliveryID != uuid.Nil && current.DeliveryID != input.DeliveryID) ||
			(current.AssignmentID != uuid.Nil && current.AssignmentID != input.AssignmentID) {
			return invalid(unchanged, input.Kind)
		}
		if current.AssignmentID == input.AssignmentID {
			return unchanged, nil
		}
		if current.Status != Confirmed || current.DeliveryStatus != WaitingForDriver {
			return invalid(unchanged, input.Kind)
		}
		next.DeliveryID = input.DeliveryID
		next.AssignmentID = input.AssignmentID
		next.DeliveryStatus = DeliveryDriverAssigned
		return join(next), nil

	case PickedUpFact, DeliveryStarted, DeliveryCompleted:
		if beforeConfirmation(current.Status) || current.DeliveryID == uuid.Nil || current.AssignmentID == uuid.Nil {
			return missing(unchanged, input.Kind)
		}
		if !matches(current.DeliveryID, input.DeliveryID) || !matches(current.AssignmentID, input.AssignmentID) {
			return invalid(unchanged, input.Kind)
		}
		switch input.Kind {
		case PickedUpFact:
			if current.Status == PickedUp || current.Status == Delivering {
				return unchanged, nil
			}
			if current.Status == ReadyForPickup {
				next.Status = PickedUp
				next.DeliveryStatus = DeliveryPickedUp
				return change(next), nil
			}
		case DeliveryStarted:
			if current.Status == Delivering {
				return unchanged, nil
			}
			if current.Status == PickedUp {
				next.Status = Delivering
				next.DeliveryStatus = DeliveryDelivering
				return change(next), nil
			}
		case DeliveryCompleted:
			if current.Status == Delivering {
				next.Status = Delivered
				next.DeliveryStatus = DeliveryDelivered
				return change(next, OrderDelivered), nil
			}
		}
		return missing(unchanged, input.Kind)

	case DeliveryFailedFact:
		if beforeConfirmation(current.Status) {
			return missing(unchanged, input.Kind)
		}
		if input.DeliveryID == uuid.Nil ||
			(current.DeliveryID != uuid.Nil && current.DeliveryID != input.DeliveryID) ||
			(current.AssignmentID != uuid.Nil && current.AssignmentID != input.AssignmentID) ||
			(input.PickupOccurred && input.AssignmentID == uuid.Nil) {
			return invalid(unchanged, input.Kind)
		}
		if current.AssignmentID == uuid.Nil && input.AssignmentID != uuid.Nil {
			return missing(unchanged, input.Kind)
		}
		next.DeliveryID = input.DeliveryID
		next.Status = DeliveryFailed
		next.DeliveryStatus = DeliveryStatusFailed
		switch current.Status {
		case Confirmed, ReadyForPickup:
			if input.PickupOccurred {
				return missing(unchanged, input.Kind)
			}
			next.KitchenCancellationPending = true
			return change(next, KitchenCancellationRequested), nil
		case PickedUp, Delivering:
			if !input.PickupOccurred || !matches(current.AssignmentID, input.AssignmentID) {
				return invalid(unchanged, input.Kind)
			}
			next.ReviewRequired = true
			return change(next), nil
		}

	case TicketCancelled:
		// An early cancellation acknowledgment requires its own prerequisite.
		return missing(unchanged, input.Kind)
	}
	return invalid(unchanged, input.Kind)
}

func beforeConfirmation(status Status) bool {
	return status == Draft || status == PaymentPending || status == RestaurantPending
}

func matches(expected, supplied uuid.UUID) bool {
	return expected != uuid.Nil && expected == supplied
}

func invalid(result Result, trigger Trigger) (Result, error) {
	return result, fmt.Errorf("%w: %s from %s", ErrInvalidTransition, trigger, result.State.Status)
}

func missing(result Result, trigger Trigger) (Result, error) {
	return result, fmt.Errorf("%w: %s from %s", ErrMissingPredecessor, trigger, result.State.Status)
}

func join(next State) Result {
	if next.Status == Confirmed && next.KitchenStatus == KitchenReady &&
		next.DeliveryStatus == DeliveryDriverAssigned && next.AssignmentID != uuid.Nil {
		next.Status = ReadyForPickup
		return change(next, PickupAuthorized)
	}
	return change(next)
}

func change(next State, events ...EventType) Result {
	next.Version++
	outbound := make([]EventType, 0, len(events)+1)
	outbound = append(outbound, events...)
	outbound = append(outbound, ProgressUpdated)
	return Result{State: next, Changed: true, Events: outbound}
}
