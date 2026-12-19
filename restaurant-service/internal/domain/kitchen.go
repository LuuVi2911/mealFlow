package domain

import (
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/google/uuid"
)

const TicketLifetime = 2 * time.Minute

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
