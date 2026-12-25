package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/google/uuid"
)

const ChannelInApp = "IN_APP"

var ErrNotificationNotFound = errors.New("notification not found")

type NotificationView struct {
	ID            uuid.UUID       `json:"id"`
	SourceEventID string          `json:"sourceEventId"`
	OrderID       uuid.UUID       `json:"orderId,omitzero"`
	DriverVersion int64           `json:"version,omitempty"`
	Type          string          `json:"type"`
	Channel       string          `json:"channel"`
	StreamVisible bool            `json:"-"`
	Cursor        int64           `json:"cursor"`
	Payload       json.RawMessage `json:"payload"`
	CreatedAt     time.Time       `json:"createdAt"`
	ReadAt        *time.Time      `json:"readAt,omitempty"`
}

func NotificationSource(kind string) bool {
	switch kind {
	case "order.progress-updated", "restaurant.ticket-created", "delivery.offer-created", "delivery.driver-status-changed":
		return true
	default:
		return false
	}
}

// Recipient decodes the role-specific source, never caller-provided identity.
// The versioned payload schema restricts each variant to its safe fields.
func Recipient(event events.Envelope) (uuid.UUID, bool) {
	var recipient uuid.UUID
	switch event.EventType {
	case "order.progress-updated":
		var p struct {
			CustomerID   uuid.UUID `json:"customerId"`
			OrderVersion int64     `json:"orderVersion"`
		}
		if json.Unmarshal(event.Payload, &p) != nil || p.OrderVersion != event.AggregateVersion || event.AggregateID != event.OrderID {
			return uuid.Nil, false
		}
		recipient = p.CustomerID
	case "restaurant.ticket-created":
		var p struct {
			OwnerUserID      uuid.UUID `json:"ownerUserId"`
			TicketID         uuid.UUID `json:"ticketId"`
			RestaurantID     uuid.UUID `json:"restaurantId"`
			ResponseDeadline time.Time `json:"responseDeadline"`
		}
		if json.Unmarshal(event.Payload, &p) != nil || p.TicketID == uuid.Nil || p.RestaurantID == uuid.Nil || p.ResponseDeadline.IsZero() || event.AggregateVersion != 1 {
			return uuid.Nil, false
		}
		recipient = p.OwnerUserID
	case "delivery.driver-status-changed":
		var p struct {
			DriverID uuid.UUID `json:"driverId"`
		}
		if json.Unmarshal(event.Payload, &p) != nil || event.AggregateID != p.DriverID.String() || event.OrderID != "" {
			return uuid.Nil, false
		}
		recipient = p.DriverID
	case "delivery.offer-created":
		var p struct {
			DriverID  uuid.UUID `json:"driverId"`
			OfferID   uuid.UUID `json:"offerId"`
			ExpiresAt time.Time `json:"expiresAt"`
		}
		if json.Unmarshal(event.Payload, &p) != nil || p.OfferID == uuid.Nil || p.ExpiresAt.IsZero() || event.AggregateVersion != 1 {
			return uuid.Nil, false
		}
		recipient = p.DriverID
	}
	return recipient, recipient != uuid.Nil
}

// StreamData exposes the safe fact fields to their addressed recipient. The
// SSE progress contract names its order status "status" and includes orderId.
func (n NotificationView) StreamData() (json.RawMessage, error) {
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(n.Payload))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("invalid notification payload")
	}
	delete(fields, "customerId")
	delete(fields, "ownerUserId")
	delete(fields, "driverId")
	if n.Type == "delivery.driver-status-changed" {
		fields["version"] = n.DriverVersion
		return json.Marshal(fields)
	}
	fields["orderId"] = n.OrderID
	if n.Type == "order.progress-updated" {
		fields["status"] = fields["orderStatus"]
		delete(fields, "orderStatus")
	}
	return json.Marshal(fields)
}
