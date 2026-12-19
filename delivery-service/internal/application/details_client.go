package application

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	deliverycontract "github.com/LuuVi2911/mealFlow/contracts/delivery/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/google/uuid"
)

type DetailsClient struct {
	base  *url.URL
	token string
	http  *http.Client
}

func NewDetailsClient(raw, token string) (*DetailsClient, error) {
	base, err := url.Parse(raw)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" || base.User != nil || (base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("invalid DELIVERY_ORDER_URL")
	}
	if token == "" || strings.ContainsFunc(token, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }) {
		return nil, errors.New("missing or invalid ORDER_DELIVERY_SERVICE_TOKEN")
	}
	return &DetailsClient{base: base, token: token, http: &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *DetailsClient) Fetch(ctx context.Context, order, ref uuid.UUID) (deliverycontract.Details, error) {
	target := *c.base
	target.Path = "/internal/orders/" + order.String() + "/delivery-details"
	target.RawQuery = url.Values{"deliveryRef": []string{ref.String()}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return deliverycontract.Details{}, domain.ErrDetailsUnavailable
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(req)
	if err != nil {
		return deliverycontract.Details{}, domain.ErrDetailsUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return deliverycontract.Details{}, domain.ErrDetailsUnavailable
	}
	const maxDetailsBytes = 64 * 1024
	// Read one byte beyond the limit so a valid prefix cannot hide extra data.
	body, err := io.ReadAll(io.LimitReader(response.Body, maxDetailsBytes+1))
	if err != nil || len(body) > maxDetailsBytes {
		return deliverycontract.Details{}, domain.ErrDetailsUnavailable
	}
	var details deliverycontract.Details
	if err := json.Unmarshal(body, &details); err != nil || details.OrderID != order || details.DeliveryRef != ref || details.DestinationID == "" {
		return deliverycontract.Details{}, domain.ErrDetailsUnavailable
	}
	return details, nil
}
