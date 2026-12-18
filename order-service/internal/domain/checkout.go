package domain

import (
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
)

var ErrIdempotencyConflict = errors.New("idempotency key already used with different checkout")

type CheckoutRequest struct {
	QuoteID         uuid.UUID `json:"quoteId"`
	ExpectedVersion int64     `json:"expectedVersion"`
}

func (r CheckoutRequest) Fingerprint(orderID uuid.UUID) ([sha256.Size]byte, error) {
	canonical := struct {
		Method    string    `json:"method"`
		Operation string    `json:"operation"`
		OrderID   uuid.UUID `json:"orderId"`
		CheckoutRequest
	}{"POST", "checkout", orderID, r}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

type CheckoutView struct {
	OrderID          uuid.UUID `json:"orderId"`
	QuoteID          uuid.UUID `json:"quoteId"`
	Status           Status    `json:"status"`
	Version          int64     `json:"version"`
	PaymentAttemptID uuid.UUID `json:"paymentAttemptId"`
}
