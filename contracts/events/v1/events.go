// Package events defines the version 1 domain event wire contracts.
package events

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

const (
	UserTopic         = "mealflow.user.events.v1"
	OrderTopic        = "mealflow.order.events.v1"
	PaymentTopic      = "mealflow.payment.events.v1"
	RestaurantTopic   = "mealflow.restaurant.events.v1"
	DeliveryTopic     = "mealflow.delivery.events.v1"
	NotificationTopic = "mealflow.notification.events.v1"
)

func Topics() []string {
	return []string{UserTopic, OrderTopic, PaymentTopic, RestaurantTopic, DeliveryTopic, NotificationTopic}
}

type Envelope struct {
	EventID          string          `json:"eventId"`
	EventType        string          `json:"eventType"`
	EventVersion     int             `json:"eventVersion"`
	OccurredAt       time.Time       `json:"occurredAt"`
	Producer         string          `json:"producer"`
	AggregateID      string          `json:"aggregateId"`
	AggregateVersion int64           `json:"aggregateVersion"`
	OrderID          string          `json:"orderId,omitempty"`
	PartitionKey     string          `json:"partitionKey"`
	CorrelationID    string          `json:"correlationId"`
	CausationID      string          `json:"causationId"`
	Payload          json.RawMessage `json:"payload"`
}

type Route struct {
	Producer       string `json:"producer"`
	Topic          string `json:"topic"`
	Consumer       string `json:"consumer"`
	OrderRelated   bool   `json:"orderRelated"`
	KeyField       string `json:"keyField"`
	AggregateField string `json:"aggregateField"`
}

type contract struct {
	Route
	Schema   json.RawMessage `json:"schema"`
	compiled *jsonschema.Schema
}

//go:embed contracts.json
var definitions []byte

var contracts = sync.OnceValues(loadContracts)

func loadContracts() (map[string]contract, error) {
	var values map[string]contract
	if err := json.Unmarshal(definitions, &values); err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.Draft = jsonschema.Draft7
	compiler.AssertFormat = true
	for name, value := range values {
		location := "https://mealflow.local/contracts/events/v1/" + name + ".json"
		if err := compiler.AddResource(location, bytes.NewReader(value.Schema)); err != nil {
			return nil, err
		}
		compiled, err := compiler.Compile(location)
		if err != nil {
			return nil, err
		}
		value.compiled = compiled
		values[name] = value
	}
	return values, nil
}

// Decode validates a workflow envelope without modifying the original bytes.
// Archive consumers must retain raw broker records independently, even on failure.
func Decode(raw []byte) (Envelope, Route, error) {
	var envelope Envelope
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return Envelope{}, Route{}, fmt.Errorf("decode event: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Envelope{}, Route{}, errors.New("unexpected data after event envelope")
	}
	if envelope.EventID == "" || envelope.EventVersion != 1 || envelope.AggregateID == "" ||
		envelope.AggregateVersion < 1 || envelope.PartitionKey == "" || envelope.CorrelationID == "" ||
		envelope.CausationID == "" || envelope.OccurredAt.IsZero() {
		return Envelope{}, Route{}, errors.New("missing or unsupported event metadata")
	}
	_, offset := envelope.OccurredAt.Zone()
	if offset != 0 {
		return Envelope{}, Route{}, errors.New("event occurrence time must be UTC")
	}

	all, err := contracts()
	if err != nil {
		return Envelope{}, Route{}, fmt.Errorf("load event contracts: %w", err)
	}
	definition, ok := all[envelope.EventType]
	if !ok || definition.Producer != envelope.Producer {
		return Envelope{}, Route{}, errors.New("unknown event type or wrong producer")
	}
	var payload any
	payloadDecoder := json.NewDecoder(bytes.NewReader(envelope.Payload))
	payloadDecoder.UseNumber()
	if err := payloadDecoder.Decode(&payload); err != nil {
		return Envelope{}, Route{}, fmt.Errorf("decode payload: %w", err)
	}
	if err := definition.compiled.Validate(payload); err != nil {
		return Envelope{}, Route{}, errors.New("payload does not match event contract")
	}
	fields := payload.(map[string]any) // All compiled payload schemas require an object.
	if definition.OrderRelated {
		if envelope.OrderID == "" || envelope.OrderID != envelope.PartitionKey ||
			(envelope.EventType == "order.view-updated" && envelope.AggregateID != envelope.OrderID) {
			return Envelope{}, Route{}, errors.New("order event must be keyed by its order ID")
		}
	} else if envelope.OrderID != "" || envelope.PartitionKey != fields[definition.KeyField] {
		return Envelope{}, Route{}, errors.New("standalone event has incorrect key")
	}
	if definition.AggregateField != "" && envelope.AggregateID != fields[definition.AggregateField] {
		return Envelope{}, Route{}, errors.New("aggregate does not match payload")
	}
	return envelope, definition.Route, nil
}
