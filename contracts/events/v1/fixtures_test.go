package events

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestEventFixtures(t *testing.T) {
	expected := map[string]string{
		"user.registered":            "archive",
		"restaurant.profile-updated": "search-service", "food-item.created": "search-service", "food-item.updated": "search-service", "food-item.archived": "search-service",
		"order.draft-expired": "archive", "order.cancelled": "archive", "order.payment-requested": "payment-service",
		"payment.authorized": "order-service", "payment.failed": "order-service",
		"order.restaurant-requested": "restaurant-service", "restaurant.ticket-created": "notification-service",
		"restaurant.order-accepted": "order-service", "restaurant.order-rejected": "order-service",
		"restaurant.preparation-started": "order-service", "restaurant.food-ready": "order-service", "restaurant.ticket-cancelled": "order-service",
		"order.delivery-requested": "delivery-service", "delivery.offer-created": "notification-service",
		"delivery.driver-status-changed": "notification-service",
		"delivery.driver-assigned":       "order-service", "order.pickup-authorized": "delivery-service",
		"delivery.order-picked-up": "order-service", "delivery.started": "order-service", "delivery.completed": "order-service", "delivery.failed": "order-service",
		"order.kitchen-cancellation-requested": "restaurant-service", "order.progress-updated": "notification-service",
		"order.view-updated": "order-query-service", "order.delivered": "search-service", "notification.created": "archive", "notification.delivery-succeeded": "archive", "notification.delivery-failed": "archive",
	}

	topics := map[string]bool{}
	for eventType, consumer := range expected {
		t.Run(eventType, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("fixtures", eventType+".json"))
			if err != nil {
				t.Fatal(err)
			}
			envelope, route, err := Decode(raw)
			if err != nil {
				t.Fatal(err)
			}
			if envelope.EventType != eventType || route.Consumer != consumer || route.Producer != envelope.Producer {
				t.Fatalf("unexpected contract %s: %+v", envelope.EventType, route)
			}
			topics[route.Topic] = true
			var value map[string]any
			if err := json.Unmarshal(raw, &value); err != nil {
				t.Fatal(err)
			}
			if eventType == "delivery.driver-status-changed" {
				value["orderId"] = "order"
				requireInvalid(t, value)
				delete(value, "orderId")
				payload := value["payload"].(map[string]any)
				payload["customerId"] = "customer"
				requireInvalid(t, value)
				delete(payload, "customerId")
				payload["status"] = "UNKNOWN"
				requireInvalid(t, value)
				payload["status"] = "AVAILABLE"
			}
			if eventType == "order.view-updated" {
				value["aggregateId"] = "wrong-order"
				requireInvalid(t, value)
				value["aggregateId"] = envelope.AggregateID
			}
			value["eventId"] = ""
			requireInvalid(t, value)
			delete(value, "eventId")
			requireInvalid(t, value)
			value["eventId"] = envelope.EventID
			value["eventVersion"] = 2
			requireInvalid(t, value)
			value["eventVersion"] = 1
			value["partitionKey"] = "wrong-key"
			requireInvalid(t, value)
			value["partitionKey"] = envelope.PartitionKey
			value["producer"] = "wrong-service"
			requireInvalid(t, value)
		})
	}
	if len(topics) != 6 || len(Topics()) != 6 {
		t.Fatalf("expected six topics, found %d / %d", len(topics), len(Topics()))
	}
	for _, topic := range Topics() {
		if !topics[topic] {
			t.Fatalf("no fixture for topic %s", topic)
		}
	}

	for _, name := range []string{"order.restaurant-requested", "delivery.offer-created", "order.view-updated"} {
		raw, err := os.ReadFile(filepath.Join("fixtures", name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		payload := value["payload"].(map[string]any)
		for _, forbidden := range []string{"destinationId", "deliveryInstructions", "address"} {
			payload[forbidden] = "forbidden"
			requireInvalid(t, value)
			delete(payload, forbidden)
		}
	}

	malformed, err := os.ReadFile("fixtures/malformed.bin")
	if err != nil || len(malformed) == 0 {
		t.Fatal("missing malformed binary fixture", err)
	}
	if _, _, err := Decode(malformed); err == nil {
		t.Fatal("accepted malformed bytes")
	}

	duplicate := readSequence(t, "duplicate.json")
	if len(duplicate) != 2 || !bytes.Equal(duplicate[0], duplicate[1]) {
		t.Fatal("expected identical duplicate envelope bytes")
	}
	for _, raw := range duplicate {
		if _, _, err := Decode(raw); err != nil {
			t.Fatal(err)
		}
	}
	reversed := readSequence(t, "reversed.json")
	if len(reversed) != 2 {
		t.Fatal("expected two valid events")
	}
	first, _, err := Decode(reversed[0])
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := Decode(reversed[1])
	if err != nil {
		t.Fatal(err)
	}
	if first.CausationID != second.EventID || first.CorrelationID != second.CorrelationID {
		t.Fatal("expected valid dependent event before its causal predecessor")
	}
}

func requireInvalid(t *testing.T, value map[string]any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Decode(raw); err == nil {
		t.Fatalf("accepted invalid %s event", value["eventType"])
	}
}

func readSequence(t *testing.T, name string) []json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("fixtures", name))
	if err != nil {
		t.Fatal(err)
	}
	var sequence []json.RawMessage
	if err := json.Unmarshal(raw, &sequence); err != nil {
		t.Fatal(err)
	}
	return sequence
}
