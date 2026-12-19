package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

var (
	ErrInvalidLocation     = errors.New("invalid location")
	ErrOutsideDeliveryZone = errors.New("outside delivery zone")
)

const (
	pickupKind      = "PICKUP"
	destinationKind = "DESTINATION"
)

type location struct {
	ID   string `json:"id"`
	Zone string `json:"zone"`
	Kind string `json:"kind"`
}

type route struct {
	FromZone         string `json:"fromZone"`
	ToZone           string `json:"toZone"`
	DistanceMeters   int64  `json:"distanceMeters"`
	FeeMinor         int64  `json:"feeMinor"`
	EstimatedMinutes int    `json:"estimatedMinutes"`
}

type fixture struct {
	RouteVersion int64      `json:"routeVersion"`
	Currency     string     `json:"currency"`
	Locations    []location `json:"locations"`
	Routes       []route    `json:"routes"`
}

type zonePair struct {
	from string
	to   string
}

// RouteTable is a validated immutable view of one version of Delivery's local route fixture.
type RouteTable struct {
	version   int64
	currency  string
	locations map[string]location
	routes    map[zonePair]route
}

// RouteQuote contains the authoritative terms that Order can freeze at checkout.
type RouteQuote struct {
	FeeMinor         int64  `json:"feeMinor"`
	Currency         string `json:"currency"`
	EstimatedMinutes int    `json:"estimatedMinutes"`
	RouteVersion     int64  `json:"routeVersion"`
	PickupZone       string `json:"pickupZone"`
	DestinationZone  string `json:"destinationZone"`
}

func ParseRouteTable(reader io.Reader) (*RouteTable, error) {
	var source fixture
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&source); err != nil {
		return nil, fmt.Errorf("decode route fixture: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("route fixture must contain one JSON object")
	}
	if source.RouteVersion <= 0 || !validCurrency(source.Currency) {
		return nil, errors.New("route fixture needs a positive version and currency")
	}
	if len(source.Locations) == 0 || len(source.Routes) == 0 {
		return nil, errors.New("route fixture needs locations and routes")
	}

	table := &RouteTable{
		version:   source.RouteVersion,
		currency:  source.Currency,
		locations: make(map[string]location, len(source.Locations)),
		routes:    make(map[zonePair]route, len(source.Routes)),
	}
	pickupZones := make(map[string]struct{})
	destinationZones := make(map[string]struct{})
	for i, item := range source.Locations {
		if !validID(item.ID) || !validID(item.Zone) {
			return nil, fmt.Errorf("invalid ID or zone for location %d", i)
		}
		if _, exists := table.locations[item.ID]; exists {
			return nil, fmt.Errorf("duplicate location at index %d", i)
		}
		switch item.Kind {
		case pickupKind:
			pickupZones[item.Zone] = struct{}{}
		case destinationKind:
			destinationZones[item.Zone] = struct{}{}
		default:
			return nil, fmt.Errorf("invalid kind for location %d", i)
		}
		table.locations[item.ID] = item
	}

	for i, item := range source.Routes {
		_, hasPickup := pickupZones[item.FromZone]
		_, hasDestination := destinationZones[item.ToZone]
		if !hasPickup || !hasDestination {
			return nil, fmt.Errorf("unknown pickup or destination zone for route %d", i)
		}
		validTerms := item.DistanceMeters > 0 && item.FeeMinor > 0 && item.EstimatedMinutes > 0
		if !validTerms {
			return nil, fmt.Errorf("non-positive terms for route %d", i)
		}
		key := zonePair{from: item.FromZone, to: item.ToZone}
		if _, exists := table.routes[key]; exists {
			return nil, fmt.Errorf("duplicate directed route at index %d", i)
		}
		table.routes[key] = item
	}
	return table, nil
}

func (table *RouteTable) Quote(pickupID, destinationID string) (RouteQuote, error) {
	pickup, hasPickup := table.locations[pickupID]
	destination, hasDestination := table.locations[destinationID]
	validPickup := hasPickup && pickup.Kind == pickupKind
	validDestination := hasDestination && destination.Kind == destinationKind
	if !validPickup || !validDestination {
		return RouteQuote{}, ErrInvalidLocation
	}
	terms, exists := table.routes[zonePair{from: pickup.Zone, to: destination.Zone}]
	if !exists {
		return RouteQuote{}, ErrOutsideDeliveryZone
	}
	return RouteQuote{
		FeeMinor:         terms.FeeMinor,
		Currency:         table.currency,
		EstimatedMinutes: terms.EstimatedMinutes,
		RouteVersion:     table.version,
		PickupZone:       pickup.Zone,
		DestinationZone:  destination.Zone,
	}, nil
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

func validID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// HasZone constrains synthetic driver seed locations to the configured fixture.
func (table *RouteTable) HasZone(zone string) bool {
	for _, location := range table.locations {
		if location.Zone == zone {
			return true
		}
	}
	return false
}
