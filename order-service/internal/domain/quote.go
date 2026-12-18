package domain

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/google/uuid"
)

var (
	ErrQuoteDependency = errors.New("quote dependency unavailable or invalid response")
	ErrQuoteChanged    = errors.New("quote source validity expired")
)

type QuoteRejected struct{ Code string }

func (e *QuoteRejected) Error() string { return e.Code }

type RouteQuote struct {
	FeeMinor         int64  `json:"feeMinor"`
	Currency         string `json:"currency"`
	EstimatedMinutes int32  `json:"estimatedMinutes"`
	RouteVersion     int64  `json:"routeVersion"`
	PickupZone       string `json:"pickupZone"`
	DestinationZone  string `json:"destinationZone"`
}

type QuoteView struct {
	OrderID          uuid.UUID `json:"orderId"`
	DraftVersion     int64     `json:"draftVersion"`
	QuoteID          uuid.UUID `json:"quoteId"`
	SubtotalMinor    int64     `json:"subtotalMinor"`
	DeliveryFeeMinor int64     `json:"deliveryFeeMinor"`
	TotalMinor       int64     `json:"totalMinor"`
	Currency         string    `json:"currency"`
	RouteVersion     int64     `json:"routeVersion"`
	EstimatedMinutes int32     `json:"estimatedMinutes"`
	ValidUntil       time.Time `json:"validUntil"`
}

func (d DraftData) RestaurantRequest() (quotes.RestaurantRequest, error) {
	if d.RestaurantID == nil || *d.RestaurantID == uuid.Nil || len(d.Items) == 0 ||
		d.Delivery == nil || d.Delivery.Method != HomeDelivery || d.Delivery.DestinationID == "" {
		return quotes.RestaurantRequest{}, ErrInvalidDraft
	}
	request := quotes.RestaurantRequest{Items: make([]quotes.RestaurantLine, 0, len(d.Items))}
	for _, item := range d.Items {
		request.Items = append(request.Items, quotes.RestaurantLine{FoodID: item.FoodID, Quantity: item.Quantity, OptionIDs: item.OptionIDs})
	}
	return request, nil
}

// ValidateMenu checks that every authoritative line matches the requested item,
// quantity and selection and that the subtotal is representable in minor units.
func ValidateMenu(id uuid.UUID, request quotes.RestaurantRequest, menu quotes.RestaurantQuote) error {
	if menu.RestaurantID != id || menu.PickupID == "" || menu.PickupZone == "" ||
		menu.MenuVersion < 1 || !validCurrency(menu.Currency) || menu.ValidUntil.IsZero() || len(menu.Items) != len(request.Items) {
		return ErrQuoteDependency
	}
	var subtotal int64
	for i, item := range menu.Items {
		line := request.Items[i]
		if item.FoodID != line.FoodID || item.Quantity != line.Quantity || item.Quantity <= 0 ||
			item.Name == "" || item.FoodVersion < 1 || item.Currency != menu.Currency ||
			item.UnitPriceMinor < 0 || item.UnitPriceMinor > math.MaxInt64/int64(item.Quantity) || !matchingOptions(line.OptionIDs, item.Options) {
			return ErrQuoteDependency
		}
		amount := item.UnitPriceMinor * int64(item.Quantity)
		if subtotal > math.MaxInt64-amount {
			return ErrQuoteDependency
		}
		subtotal += amount
	}
	if subtotal != menu.SubtotalMinor {
		return ErrQuoteDependency
	}
	return nil
}

func matchingOptions(requested []string, options []quotes.OptionSnapshot) bool {
	if len(requested) != len(options) {
		return false
	}
	ids := slices.Clone(requested)
	slices.Sort(ids)
	for i, option := range options {
		if option.OptionID == "" || option.Name == "" || option.OptionID != ids[i] || (i > 0 && ids[i] == ids[i-1]) {
			return false
		}
	}
	return true
}

func validCurrency(currency string) bool {
	if len(currency) != 3 {
		return false
	}
	for _, c := range currency {
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}

func ValidateRoute(menu quotes.RestaurantQuote, route RouteQuote) error {
	if route.Currency != menu.Currency {
		return &QuoteRejected{Code: "CURRENCY_MISMATCH"}
	}
	if route.RouteVersion < 1 || route.EstimatedMinutes < 0 || route.PickupZone != menu.PickupZone || route.DestinationZone == "" ||
		route.FeeMinor < 0 || menu.SubtotalMinor > math.MaxInt64-route.FeeMinor {
		return ErrQuoteDependency
	}
	return nil
}

// TermsFingerprint binds the price, identities, names, options and versions to
// the route and destination. Expiration is stored and validated independently.
func TermsFingerprint(menu quotes.RestaurantQuote, route RouteQuote, destinationID string) ([sha256.Size]byte, error) {
	menu.ValidUntil = time.Time{}
	terms := struct {
		Menu          quotes.RestaurantQuote `json:"menu"`
		Route         RouteQuote             `json:"route"`
		DestinationID string                 `json:"destinationId"`
	}{menu, route, destinationID}
	raw, err := json.Marshal(terms)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
