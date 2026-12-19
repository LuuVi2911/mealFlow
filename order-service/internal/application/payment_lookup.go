package application

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
)

var errPaymentLookup = errors.New("payment lookup unavailable or invalid response")

type PaymentLookup struct {
	endpoint internalEndpoint
	http     *http.Client
}

func NewPaymentLookup(rawURL, token string) (*PaymentLookup, error) {
	endpoint, err := newInternalEndpoint(rawURL, token)
	if err != nil {
		return nil, err
	}
	return &PaymentLookup{endpoint: endpoint, http: &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (p *PaymentLookup) Lookup(ctx context.Context, id uuid.UUID) ([]byte, bool, error) {
	target := *p.endpoint.base
	target.Path = "/internal/payments/by-order/" + id.String()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, false, errPaymentLookup
	}
	req.Header.Set("Authorization", "Bearer "+p.endpoint.token)
	req.Header.Set("X-Request-ID", uuid.NewString())
	response, err := p.http.Do(req)
	if err != nil {
		return nil, false, errPaymentLookup
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxInternalResponse+1))
	if err != nil || len(raw) > maxInternalResponse {
		return nil, false, errPaymentLookup
	}
	if response.StatusCode == http.StatusOK {
		return raw, true, nil
	}
	if response.StatusCode == http.StatusNotFound {
		var envelope struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &envelope) == nil && envelope.Error.Code == "PAYMENT_NOT_FOUND" {
			return nil, false, nil
		}
	}
	return nil, false, errPaymentLookup
}
