package domain

import "github.com/google/uuid"

type RestaurantSnapshot struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	PickupID    string `json:"pickupId"`
	Zone        string `json:"zone"`
}

type RestaurantFact struct {
	RestaurantID  uuid.UUID          `json:"restaurantId"`
	SourceVersion int64              `json:"sourceVersion"`
	Archived      bool               `json:"archived"`
	Snapshot      RestaurantSnapshot `json:"snapshot"`
}

type FoodSnapshot struct {
	Name           string    `json:"name"`
	Description    string    `json:"description"`
	UnitPriceMinor int64     `json:"unitPriceMinor"`
	Currency       string    `json:"currency"`
	Available      bool      `json:"available"`
	CategoryID     uuid.UUID `json:"categoryId"`
}

type FoodFact struct {
	RestaurantID  uuid.UUID    `json:"restaurantId"`
	FoodID        uuid.UUID    `json:"foodId"`
	SourceVersion int64        `json:"sourceVersion"`
	Archived      bool         `json:"archived"`
	Snapshot      FoodSnapshot `json:"snapshot"`
}

func CatalogEvent(kind string) bool {
	switch kind {
	case "restaurant.profile-updated", "food-item.created", "food-item.updated", "food-item.archived":
		return true
	default:
		return false
	}
}

func (p FoodFact) Valid() bool {
	if p.RestaurantID == uuid.Nil || p.FoodID == uuid.Nil || p.Snapshot.CategoryID == uuid.Nil || p.SourceVersion < 1 || len(p.Snapshot.Currency) != 3 || p.Archived && p.Snapshot.Available {
		return false
	}
	for _, c := range p.Snapshot.Currency {
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}

// SearchDocument is an immutable job payload. Its local document version
// advances for either source entity; an incomplete parent stays hidden.
type SearchDocument struct {
	FoodID                uuid.UUID `json:"foodId"`
	RestaurantID          uuid.UUID `json:"restaurantId"`
	CategoryID            uuid.UUID `json:"categoryId"`
	Name                  string    `json:"name"`
	Description           string    `json:"description"`
	RestaurantName        string    `json:"restaurantName"`
	RestaurantDescription string    `json:"restaurantDescription"`
	PickupID              string    `json:"pickupId"`
	PickupZone            string    `json:"pickupZone"`
	UnitPriceMinor        int64     `json:"unitPriceMinor"`
	Currency              string    `json:"currency"`
	Available             bool      `json:"available"`
	Archived              bool      `json:"archived"`
	Popularity            int64     `json:"popularity"`
	SourceVersion         int64     `json:"sourceVersion"`
	RestaurantVersion     int64     `json:"restaurantVersion"`
	DocumentVersion       int64     `json:"documentVersion"`
}
