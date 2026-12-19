package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/google/uuid"
)

const maxInternalResponse = 1 << 20

type internalEndpoint struct {
	base  *url.URL
	token string
}

type QuoteClient struct {
	restaurant, delivery internalEndpoint
	http                 *http.Client
}

func NewQuoteClient(restaurantURL, restaurantToken, deliveryURL, deliveryToken string) (*QuoteClient, error) {
	restaurant, err := newInternalEndpoint(restaurantURL, restaurantToken)
	if err != nil {
		return nil, fmt.Errorf("restaurant quote configuration: %w", err)
	}
	delivery, err := newInternalEndpoint(deliveryURL, deliveryToken)
	if err != nil {
		return nil, fmt.Errorf("delivery quote configuration: %w", err)
	}
	return &QuoteClient{restaurant: restaurant, delivery: delivery, http: &http.Client{
		Timeout:       time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func newInternalEndpoint(raw, token string) (internalEndpoint, error) {
	base, err := url.Parse(raw)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" || base.User != nil ||
		(base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.Fragment != "" {
		return internalEndpoint{}, errors.New("invalid internal service base URL")
	}
	if token == "" || strings.ContainsFunc(token, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }) {
		return internalEndpoint{}, errors.New("missing or invalid internal service token")
	}
	return internalEndpoint{base: base, token: token}, nil
}

func (c *QuoteClient) Restaurant(ctx context.Context, actor RequestIdentity, id uuid.UUID, request quotes.RestaurantRequest) (quotes.RestaurantQuote, error) {
	var response quotes.RestaurantQuote
	err := c.post(ctx, actor, c.restaurant, "/internal/restaurants/"+id.String()+"/quote", request, &response)
	return response, err
}

func (c *QuoteClient) Delivery(ctx context.Context, actor RequestIdentity, pickupID, destinationID string) (domain.RouteQuote, error) {
	request := struct {
		PickupID      string `json:"pickupId"`
		DestinationID string `json:"destinationId"`
	}{pickupID, destinationID}
	// Zero is a possible explicit fee, so a missing amount must be distinguishable.
	var response struct {
		FeeMinor         *int64 `json:"feeMinor"`
		Currency         string `json:"currency"`
		EstimatedMinutes *int32 `json:"estimatedMinutes"`
		RouteVersion     int64  `json:"routeVersion"`
		PickupZone       string `json:"pickupZone"`
		DestinationZone  string `json:"destinationZone"`
	}
	if err := c.post(ctx, actor, c.delivery, "/internal/delivery/quote", request, &response); err != nil {
		return domain.RouteQuote{}, err
	}
	if response.FeeMinor == nil || response.EstimatedMinutes == nil {
		return domain.RouteQuote{}, domain.ErrQuoteDependency
	}
	return domain.RouteQuote{FeeMinor: *response.FeeMinor, Currency: response.Currency, EstimatedMinutes: *response.EstimatedMinutes, RouteVersion: response.RouteVersion, PickupZone: response.PickupZone, DestinationZone: response.DestinationZone}, nil
}

func (c *QuoteClient) post(ctx context.Context, actor RequestIdentity, endpoint internalEndpoint, path string, input, output any) error {
	raw, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("encode quote request: %w", err)
	}
	target := *endpoint.base
	target.Path = path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("create quote request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+endpoint.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", actor.RequestID)
	req.Header.Set("X-Correlation-ID", actor.CorrelationID)
	resp, err := c.http.Do(req)
	if err != nil {
		return domain.ErrQuoteDependency
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxInternalResponse+1))
	if err != nil || len(body) > maxInternalResponse {
		return domain.ErrQuoteDependency
	}
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(body, output); err != nil {
			return domain.ErrQuoteDependency
		}
		return nil
	}
	if resp.StatusCode == http.StatusUnprocessableEntity || resp.StatusCode == http.StatusNotFound {
		var envelope struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(body, &envelope) == nil {
			switch envelope.Error.Code {
			case "RESTAURANT_CLOSED", "RESTAURANT_NOT_FOUND", "INVALID_ITEMS", "INVALID_OPTIONS", "CURRENCY_MISMATCH", "INVALID_AMOUNT", "INVALID_LOCATION", "OUTSIDE_DELIVERY_ZONE":
				return &domain.QuoteRejected{Code: envelope.Error.Code}
			}
		}
	}
	return domain.ErrQuoteDependency
}
