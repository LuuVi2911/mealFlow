package domain

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/google/uuid"
)

var (
	ErrRestaurantClosed = errors.New("restaurant is closed")
	ErrQuoteItems       = errors.New("invalid quote items")
	ErrQuoteOptions     = errors.New("invalid selected options")
	ErrQuoteCurrency    = errors.New("mixed quote currency")
	ErrQuoteAmount      = errors.New("quote amount out of range")
)

// QuoteSnapshot contains data from one consistent, unlocked catalog read.
type QuoteSnapshot struct {
	RestaurantID uuid.UUID
	PickupID     string
	PickupZone   string
	MenuVersion  int64
	ValidUntil   time.Time
	Foods        []Food
}

func QuoteFoodIDs(request quotes.RestaurantRequest) ([]uuid.UUID, error) {
	if len(request.Items) == 0 {
		return nil, ErrQuoteItems
	}
	ids := make([]uuid.UUID, 0, len(request.Items))
	for _, line := range request.Items {
		if line.FoodID == uuid.Nil || line.Quantity <= 0 {
			return nil, ErrQuoteItems
		}
		ids = append(ids, line.FoodID)
	}
	return ids, nil
}

// AssembleQuote keeps input line order and normalizes selected options by ID.
// A single invalid line invalidates the entire quote.
func AssembleQuote(snapshot QuoteSnapshot, request quotes.RestaurantRequest, at time.Time) (quotes.RestaurantQuote, error) {
	if !snapshot.ValidUntil.After(at) {
		return quotes.RestaurantQuote{}, ErrRestaurantClosed
	}
	if _, err := QuoteFoodIDs(request); err != nil {
		return quotes.RestaurantQuote{}, err
	}
	foods := make(map[uuid.UUID]Food, len(snapshot.Foods))
	for _, food := range snapshot.Foods {
		foods[food.FoodID] = food
	}
	quote := quotes.RestaurantQuote{RestaurantID: snapshot.RestaurantID, PickupID: snapshot.PickupID, PickupZone: snapshot.PickupZone, MenuVersion: snapshot.MenuVersion, ValidUntil: snapshot.ValidUntil.UTC(), Items: make([]quotes.RestaurantItem, 0, len(request.Items))}
	for _, line := range request.Items {
		food, ok := foods[line.FoodID]
		if !ok {
			return quotes.RestaurantQuote{}, ErrQuoteItems
		}
		if quote.Currency == "" {
			quote.Currency = food.Currency
		}
		if food.Currency != quote.Currency {
			return quotes.RestaurantQuote{}, ErrQuoteCurrency
		}
		options, err := selectedOptions(food.Options, line.OptionIDs)
		if err != nil {
			return quotes.RestaurantQuote{}, err
		}
		if food.UnitPriceMinor < 0 || food.UnitPriceMinor > math.MaxInt64/int64(line.Quantity) {
			return quotes.RestaurantQuote{}, ErrQuoteAmount
		}
		amount := food.UnitPriceMinor * int64(line.Quantity)
		if quote.SubtotalMinor > math.MaxInt64-amount {
			return quotes.RestaurantQuote{}, ErrQuoteAmount
		}
		quote.SubtotalMinor += amount
		quote.Items = append(quote.Items, quotes.RestaurantItem{FoodID: food.FoodID, Name: food.Name, Quantity: line.Quantity, UnitPriceMinor: food.UnitPriceMinor, Currency: food.Currency, FoodVersion: food.Version, Options: options})
	}
	return quote, nil
}

func selectedOptions(raw json.RawMessage, selected []string) ([]quotes.OptionSnapshot, error) {
	result := make([]quotes.OptionSnapshot, 0, len(selected))
	if len(selected) == 0 {
		return result, nil
	}
	var available []quotes.OptionSnapshot
	if err := json.Unmarshal(raw, &available); err != nil {
		return nil, ErrQuoteOptions
	}
	byID := make(map[string]quotes.OptionSnapshot, len(available))
	for _, option := range available {
		if option.OptionID == "" || option.Name == "" {
			return nil, ErrQuoteOptions
		}
		if _, exists := byID[option.OptionID]; exists {
			return nil, ErrQuoteOptions
		}
		byID[option.OptionID] = option
	}
	for _, id := range selected {
		option, ok := byID[id]
		if !ok {
			return nil, ErrQuoteOptions
		}
		result = append(result, option)
		delete(byID, id) // a selected option must occur only once
	}
	sort.Slice(result, func(i, j int) bool { return result[i].OptionID < result[j].OptionID })
	return result, nil
}
