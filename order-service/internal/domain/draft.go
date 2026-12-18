package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrOrderNotFound = errors.New("order not found")
	ErrDraftExpired  = errors.New("draft expired")
	ErrDraftConflict = errors.New("draft version or state conflict")
	ErrInvalidDraft  = errors.New("invalid draft content")
)

const HomeDelivery = "HOME_DELIVERY"

type DraftLine struct {
	FoodID    uuid.UUID `json:"foodId"`
	Quantity  int32     `json:"quantity"`
	Note      string    `json:"note,omitempty"`
	OptionIDs []string  `json:"optionIds"`
}

type DraftDestination struct {
	Method        string `json:"method,omitempty"`
	DestinationID string `json:"destinationId,omitempty"`
	Instructions  string `json:"instructions,omitempty"`
}

type DraftData struct {
	RestaurantID   *uuid.UUID        `json:"restaurantId,omitempty"`
	Items          []DraftLine       `json:"items"`
	RestaurantNote string            `json:"restaurantNote,omitempty"`
	Delivery       *DraftDestination `json:"delivery,omitempty"`
}

// Validate permits incomplete drafts. Restaurant and route authority are checked
// when a complete draft is quoted, before any accepted terms are persisted.
func (d *DraftData) Validate() error {
	if d.RestaurantID != nil && *d.RestaurantID == uuid.Nil {
		return ErrInvalidDraft
	}
	if d.Items == nil {
		d.Items = []DraftLine{}
	}
	for i := range d.Items {
		line := &d.Items[i]
		if line.FoodID == uuid.Nil || line.Quantity <= 0 {
			return ErrInvalidDraft
		}
		if line.OptionIDs == nil {
			line.OptionIDs = []string{}
		}
		for _, id := range line.OptionIDs {
			if id == "" {
				return ErrInvalidDraft
			}
		}
	}
	if d.Delivery != nil && d.Delivery.Method != "" && d.Delivery.Method != HomeDelivery {
		return ErrInvalidDraft
	}
	return nil
}

type DraftPatch struct {
	ExpectedVersion int64
	SetRestaurant   bool
	RestaurantID    *uuid.UUID
	Items           *[]DraftLine
	RestaurantNote  *string
	SetDelivery     bool
	Delivery        *DraftDestination
}

func (p DraftPatch) Apply(data DraftData) (DraftData, error) {
	if !p.SetRestaurant && p.Items == nil && p.RestaurantNote == nil && !p.SetDelivery {
		return DraftData{}, ErrInvalidDraft
	}
	if p.SetRestaurant {
		data.RestaurantID = p.RestaurantID
	}
	if p.Items != nil {
		data.Items = *p.Items
	}
	if p.RestaurantNote != nil {
		data.RestaurantNote = *p.RestaurantNote
	}
	if p.SetDelivery {
		data.Delivery = p.Delivery
	}
	if err := data.Validate(); err != nil {
		return DraftData{}, err
	}
	return data, nil
}

type OrderSummary struct {
	OrderID        uuid.UUID      `json:"orderId"`
	Status         Status         `json:"status"`
	Version        int64          `json:"version"`
	CreatedAt      time.Time      `json:"createdAt"`
	ExpiresAt      time.Time      `json:"expiresAt"`
	KitchenStatus  KitchenStatus  `json:"kitchenStatus,omitempty"`
	DeliveryStatus DeliveryStatus `json:"deliveryStatus,omitempty"`
}

type DraftView struct {
	OrderSummary
	DraftData
}

type HistoryEntry struct {
	Version        int64          `json:"version"`
	Status         Status         `json:"status"`
	KitchenStatus  KitchenStatus  `json:"kitchenStatus,omitempty"`
	DeliveryStatus DeliveryStatus `json:"deliveryStatus,omitempty"`
	Cause          string         `json:"cause"`
	Reason         string         `json:"reason,omitempty"`
	OccurredAt     time.Time      `json:"occurredAt"`
}
