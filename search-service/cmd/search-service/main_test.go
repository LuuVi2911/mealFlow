package main

import (
	"context"
	"encoding/json"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestModuleSmoke(t *testing.T) {
	if serviceName != "search-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}

func TestSearchService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.RestaurantTopic, events.OrderTopic)
	address := testutil.FreeAddress(t)
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer es.Close()
	t.Setenv("SEARCH_ELASTICSEARCH_URL", es.URL)
	t.Setenv("SEARCH_HTTP_ADDR", address)
	t.Setenv("SEARCH_DATABASE_URL", database.RuntimeURL)
	t.Setenv("SEARCH_MIGRATION_DATABASE_URL", database.MigrationURL)
	t.Setenv("SEARCH_KAFKA_BROKERS", brokers[0])
	if err := run(ctx, []string{"migrate"}); err != nil {
		t.Fatal(err)
	}
	serverCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(serverCtx, []string{"serve"}) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(15 * time.Second):
			t.Error("search server did not drain")
		}
	}()
	waitFor := func(label string, check func() (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			ready, err := check()
			if err != nil {
				t.Fatal(err)
			}
			if ready {
				return
			}
			select {
			case <-deadline.Done():
				t.Fatalf("timed out %s", label)
			case <-ticker.C:
			}
		}
	}
	httpClient := &http.Client{Timeout: time.Second}
	waitFor("readiness", func() (bool, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/readyz", nil)
		if err != nil {
			return false, err
		}
		res, err := httpClient.Do(req)
		if err != nil {
			return false, nil
		}
		defer res.Body.Close()
		return res.StatusCode == 204, nil
	})
	restaurant, food := uuid.New(), uuid.New()
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	send := func(kind string, aggregate uuid.UUID, payload any) {
		t.Helper()
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "restaurant-service", AggregateID: aggregate.String(), AggregateVersion: 1, PartitionKey: restaurant.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: body})
		if err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.RestaurantTopic, Key: []byte(restaurant.String()), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	send("restaurant.profile-updated", restaurant, map[string]any{"restaurantId": restaurant, "sourceVersion": 1, "archived": false, "snapshot": map[string]any{"name": "Demo kitchen", "description": "Synthetic", "pickupId": "REST_01", "zone": "A"}})
	send("food-item.created", food, map[string]any{"restaurantId": restaurant, "foodId": food, "sourceVersion": 1, "archived": false, "snapshot": map[string]any{"name": "Soup", "description": "Synthetic", "unitPriceMinor": 1200, "currency": "EUR", "available": true, "categoryId": uuid.New()}})
	waitFor("durable projection", func() (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM indexing_jobs j JOIN food_projections f ON f.id=j.food_id WHERE f.id=$1 AND f.source_version=1 AND j.document_version=1 AND j.status IN ('PENDING','LEASED')`, food).Scan(&count)
		return count == 1, err
	})
	order := uuid.New()
	payload, err := json.Marshal(map[string]any{"restaurantId": restaurant, "items": []map[string]any{{"foodId": food, "quantity": 2}}})
	if err != nil {
		t.Fatal(err)
	}
	delivered, err := json.Marshal(events.Envelope{
		EventID: uuid.NewString(), EventType: "order.delivered", EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "order-service",
		AggregateID: order.String(), AggregateVersion: 8, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(order.String()), Value: delivered}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	waitFor("durable popularity", func() (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM food_projections f JOIN indexing_jobs j ON j.food_id=f.id AND j.document_version=f.document_version
   WHERE f.id=$1 AND f.popularity=2 AND f.document_version=2 AND (j.document->>'popularity')::bigint=2`, food).Scan(&count)
		return count == 1, err
	})
	t.Log("normal Search migrate/serve, real Kafka catalog and delivered input, durable indexing and popularity, graceful stop")
}
