package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/google/uuid"
)

var (
	ErrFoodNotFound    = errors.New("food not found")
	ErrCatalogConflict = errors.New("catalog version or identity conflict")
	ErrInvalidFood     = errors.New("invalid food fields")
)

type OwnerFood struct {
	Food
	Available bool `json:"available"`
	Archived  bool `json:"archived"`
}

type OwnerMenu struct {
	MenuID       uuid.UUID   `json:"menuId"`
	RestaurantID uuid.UUID   `json:"restaurantId"`
	MenuVersion  int64       `json:"menuVersion"`
	Items        []OwnerFood `json:"items"`
	NextCursor   string      `json:"nextCursor,omitempty"`
}

type FoodFields struct {
	CategoryID     uuid.UUID       `json:"categoryId"`
	Name           string          `json:"name"`
	Description    string          `json:"description"`
	UnitPriceMinor int64           `json:"unitPriceMinor"`
	Currency       string          `json:"currency"`
	Options        json.RawMessage `json:"options"`
	Available      bool            `json:"available"`
}

func (f *FoodFields) Normalize() error {
	f.Name = strings.TrimSpace(f.Name)
	if f.CategoryID == uuid.Nil || f.Name == "" || f.UnitPriceMinor < 0 || len(f.Currency) != 3 {
		return ErrInvalidFood
	}
	for _, c := range f.Currency {
		if c < 'A' || c > 'Z' {
			return ErrInvalidFood
		}
	}
	// Canonicalize arrays before comparing create fingerprints, preserving numbers.
	var options []any
	decoder := json.NewDecoder(bytes.NewReader(f.Options))
	decoder.UseNumber()
	if err := decoder.Decode(&options); err != nil || options == nil {
		return ErrInvalidFood
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return ErrInvalidFood
	}
	normalized, err := json.Marshal(options)
	if err != nil {
		return ErrInvalidFood
	}
	f.Options = normalized
	return nil
}

type FoodPatch struct {
	ExpectedVersion int64            `json:"expectedVersion"`
	CategoryID      *uuid.UUID       `json:"categoryId"`
	Name            *string          `json:"name"`
	Description     *string          `json:"description"`
	UnitPriceMinor  *int64           `json:"unitPriceMinor"`
	Currency        *string          `json:"currency"`
	Options         *json.RawMessage `json:"options"`
	Available       *bool            `json:"available"`
}

func (p FoodPatch) Apply(food FoodFields) (FoodFields, error) {
	if p.CategoryID == nil && p.Name == nil && p.Description == nil && p.UnitPriceMinor == nil && p.Currency == nil && p.Options == nil && p.Available == nil {
		return FoodFields{}, ErrInvalidFood
	}
	if p.CategoryID != nil {
		food.CategoryID = *p.CategoryID
	}
	if p.Name != nil {
		food.Name = *p.Name
	}
	if p.Description != nil {
		food.Description = *p.Description
	}
	if p.UnitPriceMinor != nil {
		food.UnitPriceMinor = *p.UnitPriceMinor
	}
	if p.Currency != nil {
		food.Currency = *p.Currency
	}
	if p.Options != nil {
		food.Options = *p.Options
	}
	if p.Available != nil {
		food.Available = *p.Available
	}
	if err := food.Normalize(); err != nil {
		return FoodFields{}, err
	}
	return food, nil
}
