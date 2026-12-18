package domain

import (
	"encoding/json"
	"errors"

	"github.com/google/uuid"
)

var ErrRestaurantNotFound = errors.New("restaurant not found")

type Restaurant struct {
	ID          uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	PickupID    string    `json:"pickupId"`
	Zone        string    `json:"zone"`
	TimeZone    string    `json:"timeZone"`
	Version     int64     `json:"version"`
}

type Food struct {
	FoodID         uuid.UUID       `json:"foodId"`
	CategoryID     uuid.UUID       `json:"categoryId"`
	Name           string          `json:"name"`
	Description    string          `json:"description"`
	UnitPriceMinor int64           `json:"unitPriceMinor"`
	Currency       string          `json:"currency"`
	Options        json.RawMessage `json:"options"`
	Version        int64           `json:"version"`
}

type Menu struct {
	MenuID       uuid.UUID `json:"menuId"`
	RestaurantID uuid.UUID `json:"restaurantId"`
	MenuVersion  int64     `json:"menuVersion"`
	Items        []Food    `json:"items"`
	NextCursor   string    `json:"nextCursor,omitempty"`
}

type RestaurantPage struct {
	Restaurants []Restaurant `json:"restaurants"`
	NextCursor  string       `json:"nextCursor,omitempty"`
}

const (
	DefaultPageSize = 20
	MaxPageSize     = 100
)

type Page struct {
	Cursor uuid.UUID
	Limit  int32
}
