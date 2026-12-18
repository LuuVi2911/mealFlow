package domain

import (
	"encoding/json"
	"errors"
	"io"

	"github.com/google/uuid"
)

type Decision string

const (
	Authorized Decision = "AUTHORIZED"
	Failed     Decision = "FAILED"
)

func (d Decision) valid() bool { return d == Authorized || d == Failed }
func (d Decision) EventType() string {
	if d == Authorized {
		return "payment.authorized"
	}
	return "payment.failed"
}
func (d Decision) ResultCode() string {
	if d == Authorized {
		return "APPROVED"
	}
	return "DECLINED"
}

type Fixture struct {
	defaultDecision Decision
	orders          map[uuid.UUID]Decision
}

// LoadFixture validates explicit demo policy and normalizes order identities.
func LoadFixture(r io.Reader) (Fixture, error) {
	var wire struct {
		Version         int                 `json:"version"`
		DefaultDecision Decision            `json:"defaultDecision"`
		Orders          map[string]Decision `json:"orders"`
	}
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return Fixture{}, errors.New("invalid payment fixture JSON")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Fixture{}, errors.New("trailing payment fixture JSON")
	}
	if wire.Version != 1 || !wire.DefaultDecision.valid() {
		return Fixture{}, errors.New("invalid payment fixture version or default decision")
	}
	result := Fixture{defaultDecision: wire.DefaultDecision, orders: make(map[uuid.UUID]Decision, len(wire.Orders))}
	for key, decision := range wire.Orders {
		id, err := uuid.Parse(key)
		if err != nil || id == uuid.Nil || !decision.valid() {
			return Fixture{}, errors.New("invalid payment fixture order override")
		}
		if _, exists := result.orders[id]; exists {
			return Fixture{}, errors.New("duplicate payment fixture order override")
		}
		result.orders[id] = decision
	}
	return result, nil
}

func (f Fixture) Decision(orderID uuid.UUID) Decision {
	if decision, exists := f.orders[orderID]; exists {
		return decision
	}
	return f.defaultDecision
}

type PaymentRequest struct {
	AttemptID   uuid.UUID `json:"attemptId"`
	AmountMinor int64     `json:"amountMinor"`
	Currency    string    `json:"currency"`
}

func (r PaymentRequest) Valid() bool {
	if r.AttemptID == uuid.Nil || r.AmountMinor < 0 || len(r.Currency) != 3 {
		return false
	}
	for _, c := range r.Currency {
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}
