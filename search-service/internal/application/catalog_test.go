package application_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/application"
	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/search-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSearchProjectionVersions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.RestaurantTopic)
	catalog := application.NewCatalog(database.Store)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	consumer, err := messaging.NewConsumer(brokers, "search-projection-acceptance", []string{events.RestaurantTopic}, catalog.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	restaurant, food, second, category := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	makeEvent := func(kind string, restaurant, aggregate uuid.UUID, version int64, payload any) events.Envelope {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return events.Envelope{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "restaurant-service", AggregateID: aggregate.String(), AggregateVersion: version, PartitionKey: restaurant.String(), CorrelationID: "fixture-correlation", CausationID: "fixture-source", Payload: raw}
	}
	profile := func(id uuid.UUID, version int64, name string) events.Envelope {
		return makeEvent("restaurant.profile-updated", id, id, version, map[string]any{"restaurantId": id, "sourceVersion": version, "archived": false, "snapshot": map[string]any{"name": name, "description": "Demo kitchen", "pickupId": "REST_01", "zone": "A"}})
	}
	item := func(restaurantID, id uuid.UUID, kind string, version int64, archived bool, name string) events.Envelope {
		return makeEvent(kind, restaurantID, id, version, map[string]any{"restaurantId": restaurantID, "foodId": id, "sourceVersion": version, "archived": archived, "snapshot": map[string]any{"name": name, "description": "Synthetic meal", "unitPriceMinor": 1200, "currency": "EUR", "available": !archived, "categoryId": category}})
	}
	send := func(event events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.RestaurantTopic, Key: []byte(event.PartitionKey), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		for {
			count, err := consumer.PollOnce(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			if count == 1 {
				break
			}
		}
	}
	assertFood := func(id uuid.UUID, source, document int64, archived bool, jobs int) {
		t.Helper()
		var sourceGot, documentGot int64
		var archivedGot bool
		var count int
		if err := database.Runtime.QueryRow(ctx, `SELECT source_version,document_version,archived,(SELECT count(*) FROM indexing_jobs WHERE food_id=f.id) FROM food_projections f WHERE id=$1`, id).Scan(&sourceGot, &documentGot, &archivedGot, &count); err != nil || sourceGot != source || documentGot != document || archivedGot != archived || count != jobs {
			t.Fatalf("food %d %d %t jobs=%d want %d %d %t %d: %v", sourceGot, documentGot, archivedGot, count, source, document, archived, jobs, err)
		}
	}
	send(profile(restaurant, 1, "Demo Cafe"))
	send(item(restaurant, food, "food-item.updated", 3, false, "Soup"))
	assertFood(food, 3, 1, false, 1)
	archive := item(restaurant, food, "food-item.archived", 5, true, "Soup")
	send(archive)
	send(item(restaurant, food, "food-item.updated", 4, false, "Stale Soup"))
	send(archive)
	replay := archive
	replay.EventID = uuid.NewString()
	send(replay)
	assertFood(food, 5, 2, true, 2)
	conflict := item(restaurant, food, "food-item.archived", 5, true, "Conflicting Snapshot")
	send(conflict)
	assertFood(food, 5, 2, true, 2)
	send(item(restaurant, second, "food-item.created", 1, false, "Rice Bowl"))
	assertFood(second, 1, 1, false, 1)
	send(profile(restaurant, 2, "Renamed Cafe"))
	assertFood(food, 5, 3, true, 3)
	assertFood(second, 1, 2, false, 2)
	var watermark int64
	var jobs, diagnostics int
	if err := database.Runtime.QueryRow(ctx, "SELECT (SELECT watermark FROM projection_clock),(SELECT count(*) FROM indexing_jobs),(SELECT count(*) FROM search_diagnostics)").Scan(&watermark, &jobs, &diagnostics); err != nil || watermark != 5 || jobs != 5 || diagnostics != 1 {
		t.Fatalf("projection watermark %d jobs %d diagnostics %d: %v", watermark, jobs, diagnostics, err)
	}
	checkDocument := func(id uuid.UUID, version int64, wantName string, wantArchived bool) {
		t.Helper()
		var raw []byte
		if err := database.Runtime.QueryRow(ctx, "SELECT document FROM indexing_jobs WHERE food_id=$1 AND document_version=$2", id, version).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var doc domain.SearchDocument
		if err := json.Unmarshal(raw, &doc); err != nil || doc.FoodID != id || doc.DocumentVersion != version || doc.RestaurantName != wantName || doc.Archived != wantArchived {
			t.Fatalf("job document %s %v", raw, err)
		}
	}
	checkDocument(food, 1, "Demo Cafe", false)
	checkDocument(food, 2, "Demo Cafe", true)
	checkDocument(food, 3, "Renamed Cafe", true)
	checkDocument(second, 2, "Renamed Cafe", false)
	// Food events can arrive before restaurant profile. Persist item versions
	// and issue a hidden document until the authentic profile arrives.
	earlyRestaurant, earlyFood := uuid.New(), uuid.New()
	send(item(earlyRestaurant, earlyFood, "food-item.created", 1, false, "Early Meal"))
	checkDocument(earlyFood, 1, "", true)
	send(profile(earlyRestaurant, 1, "Late Restaurant"))
	assertFood(earlyFood, 1, 2, false, 2)
	checkDocument(earlyFood, 2, "Late Restaurant", false)
	// Hold the projection clock until both independently connected workers
	// block. Parent and food changes must compose into the latest document.
	hold, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM projection_clock WHERE id=true FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, event := range []events.Envelope{profile(restaurant, 3, "Concurrent Cafe"), item(restaurant, second, "food-item.updated", 2, false, "Updated Rice")} {
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			ready <- struct{}{}
			<-start
			results <- catalog.Consume(ctx, domain.BrokerRecord{Topic: events.RestaurantTopic, Partition: 3, Offset: int64(100 + i), Key: []byte(event.PartitionKey), Value: raw})
		}()
	}
	<-ready
	<-ready
	close(start)
	waitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	locked := 0
	for locked < 2 && waitCtx.Err() == nil {
		if err := database.Runtime.QueryRow(waitCtx, `SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockProjectionClock%'`).Scan(&locked); err != nil {
			break
		}
		if locked < 2 {
			select {
			case <-ticker.C:
			case <-waitCtx.Done():
			}
		}
	}
	ticker.Stop()
	stop()
	releaseErr := hold.Rollback(ctx)
	if locked != 2 || releaseErr != nil {
		t.Fatalf("projection contention %d %v", locked, releaseErr)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	assertFood(food, 5, 4, true, 4)
	assertFood(second, 2, 4, false, 4)
	checkDocument(second, 4, "Concurrent Cafe", false)
	var raw []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT document FROM indexing_jobs WHERE food_id=$1 AND document_version=4", second).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var latest domain.SearchDocument
	if err := json.Unmarshal(raw, &latest); err != nil || latest.Name != "Updated Rice" {
		t.Fatalf("concurrent food snapshot %s %v", raw, err)
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT watermark FROM projection_clock").Scan(&watermark); err != nil || watermark != 9 {
		t.Fatalf("final watermark %d %v", watermark, err)
	}
	t.Log("versions 3,5 archived,4 stale and 5 replay; conflicting same version diagnosed; restaurant update bumps both food documents; early food hidden until profile")
}
