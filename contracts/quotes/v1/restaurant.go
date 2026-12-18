// Package quotes defines the internal quote request and response shared by
// Order and the authoritative quote services.
package quotes

import (
	"time"

	"github.com/google/uuid"
)

// RestaurantRequest contains only customer-selected identities and quantities.
// All prices, snapshots and validity times come from Restaurant.
type RestaurantRequest struct {
	Items []RestaurantLine `json:"items"`
}

type RestaurantLine struct {
	FoodID    uuid.UUID `json:"foodId"`
	Quantity  int32     `json:"quantity"`
	OptionIDs []string  `json:"optionIds,omitempty"`
}

type OptionSnapshot struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
}

type RestaurantItem struct {
	FoodID         uuid.UUID        `json:"foodId"`
	Name           string           `json:"name"`
	Quantity       int32            `json:"quantity"`
	UnitPriceMinor int64            `json:"unitPriceMinor"`
	Currency       string           `json:"currency"`
	FoodVersion    int64            `json:"foodVersion"`
	Options        []OptionSnapshot `json:"options"`
}

type RestaurantQuote struct {
	RestaurantID  uuid.UUID        `json:"restaurantId"`
	PickupID      string           `json:"pickupId"`
	PickupZone    string           `json:"pickupZone"`
	MenuVersion   int64            `json:"menuVersion"`
	Currency      string           `json:"currency"`
	SubtotalMinor int64            `json:"subtotalMinor"`
	ValidUntil    time.Time        `json:"validUntil"`
	Items         []RestaurantItem `json:"items"`
}
