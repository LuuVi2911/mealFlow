package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/application"
	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/elasticsearch"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/search-service/internal/testutil"
	"github.com/google/uuid"
)

type rebuildFixture struct {
	*elasticsearch.Client
	first             sync.Once
	started           chan struct{}
	proceed           chan struct{}
	omit              uuid.UUID
	validationOnce    sync.Once
	validated         chan struct{}
	validationProceed chan struct{}
}

func (f *rebuildFixture) IndexBatch(ctx context.Context, index string, docs []domain.SearchDocument) error {
	batch := make([]domain.SearchDocument, 0, len(docs))
	for _, doc := range docs {
		if doc.FoodID != f.omit {
			batch = append(batch, doc)
		}
	}
	if err := f.Client.IndexBatch(ctx, index, batch); err != nil {
		return err
	}
	if f.started != nil {
		f.first.Do(func() { close(f.started) })
		select {
		case <-f.proceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (f *rebuildFixture) VerifyDocuments(ctx context.Context, index string, docs []domain.SearchDocument) error {
	if err := f.Client.VerifyDocuments(ctx, index, docs); err != nil {
		return err
	}
	if f.validated != nil {
		f.validationOnce.Do(func() { close(f.validated) })
		select {
		case <-f.validationProceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestSearchRebuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	_, endpoint := testutil.Elasticsearch(t, ctx)
	client, err := elasticsearch.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	catalog := application.NewCatalog(database.Store)
	worker := application.NewIndexer(database.Store, client)
	restaurant, category, active, archived, early := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	offset := int64(0)
	send := func(topic string, event events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		offset++
		if err := catalog.Consume(ctx, domain.BrokerRecord{Topic: topic, Offset: offset, Key: []byte(event.PartitionKey), Value: raw}); err != nil {
			t.Fatal(err)
		}
	}
	makeEvent := func(kind, producer, key string, id uuid.UUID, version int64, payload any) events.Envelope {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return events.Envelope{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: producer, AggregateID: id.String(), AggregateVersion: version, PartitionKey: key, CorrelationID: "fixture", CausationID: "fixture", Payload: raw}
	}
	food := func(id uuid.UUID, version int64, name string, price int64, hidden bool) {
		t.Helper()
		kind := "food-item.updated"
		if hidden {
			kind = "food-item.archived"
		}
		send(events.RestaurantTopic, makeEvent(kind, "restaurant-service", restaurant.String(), id, version, domain.FoodFact{
			RestaurantID: restaurant, FoodID: id, SourceVersion: version, Archived: hidden,
			Snapshot: domain.FoodSnapshot{Name: name, Description: "Synthetic meal", UnitPriceMinor: price, Currency: "EUR", Available: !hidden, CategoryID: category},
		}))
	}
	send(events.RestaurantTopic, makeEvent("restaurant.profile-updated", "restaurant-service", restaurant.String(), restaurant, 1, domain.RestaurantFact{
		RestaurantID: restaurant, SourceVersion: 1, Snapshot: domain.RestaurantSnapshot{Name: "Demo Kitchen", Description: "Synthetic", PickupID: "REST_01", Zone: "A"},
	}))
	food(active, 1, "Soup", 1200, false)
	food(archived, 1, "Pasta", 1500, false)
	// Apply the migration on a populated S02 schema.
	testutil.MigrateTo(t, database.MigrationURL, 2)
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	order := uuid.New()
	delivered := makeEvent("order.delivered", "order-service", order.String(), order, 8, map[string]any{"restaurantId": restaurant, "items": []map[string]any{
		{"foodId": active, "quantity": 2}, {"foodId": archived, "quantity": 1}, {"foodId": early, "quantity": 3},
	}})
	delivered.OrderID = order.String()
	send(events.OrderTopic, delivered)
	send(events.OrderTopic, delivered)
	delivered.EventID = uuid.NewString()
	send(events.OrderTopic, delivered)
	food(early, 1, "Rice", 1300, false)
	assertPopularity := func(id uuid.UUID, want int64) {
		t.Helper()
		var got int64
		if err := database.Runtime.QueryRow(ctx, "SELECT popularity FROM food_projections WHERE id=$1", id).Scan(&got); err != nil || got != want {
			t.Fatalf("popularity %s=%d, want %d: %v", id, got, want, err)
		}
	}
	assertPopularity(active, 2)
	assertPopularity(archived, 1)
	assertPopularity(early, 3)
	drain := func() {
		t.Helper()
		for {
			claimed, err := worker.RunOnce(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !claimed {
				break
			}
		}
	}
	drain()
	old, err := client.AliasTarget(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if old != elasticsearch.InitialIndex {
		t.Fatalf("initial alias %s", old)
	}
	fixture := &rebuildFixture{Client: client, started: make(chan struct{}), proceed: make(chan struct{}), validated: make(chan struct{}), validationProceed: make(chan struct{})}
	rebuildCtx, stop := context.WithCancel(ctx)
	result := make(chan error, 1)
	done := make(chan struct{})
	defer func() { stop(); <-done }()
	go func() {
		defer close(done)
		_, err := application.NewRebuilder(database.Store, fixture).Run(rebuildCtx)
		result <- err
	}()
	select {
	case <-fixture.started:
	case err := <-result:
		t.Fatalf("rebuild ended before barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Real writes through another database session while backfill is held.
	if _, err := application.NewRebuilder(database.Store, client).Run(ctx); !errors.Is(err, repository.ErrRebuildInProgress) {
		t.Fatalf("concurrent rebuild: %v", err)
	}
	food(active, 2, "Updated Soup", 1750, false)
	close(fixture.proceed)
	select {
	case <-fixture.validated:
	case err := <-result:
		t.Fatalf("rebuild ended before validation barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// This edit arrives after the pre-cutover watermark and full snapshot
	// validation, so only the final frozen catch-up can preserve its tombstone.
	food(archived, 2, "Pasta", 1500, true)
	close(fixture.validationProceed)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	target, err := client.AliasTarget(ctx)
	if err != nil || target == old {
		t.Fatalf("new alias %s: %v", target, err)
	}
	check := func(text string, want ...uuid.UUID) []domain.SearchDocument {
		t.Helper()
		page, err := client.Search(ctx, elasticsearch.Query{Text: text, Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) != len(want) {
			t.Fatalf("query %q got %v, want %v", text, page.Items, want)
		}
		for i, id := range want {
			if page.Items[i].FoodID != id {
				t.Fatalf("query %q got %s want %s", text, page.Items[i].FoodID, id)
			}
		}
		return page.Items
	}
	items := check("Updated Soup", active)
	if items[0].UnitPriceMinor != 1750 || items[0].Popularity != 2 {
		t.Fatalf("stale rebuild document %+v", items[0])
	}
	check("Pasta")
	if total, err := client.CountDocuments(ctx, old, false); err != nil || total != 3 {
		t.Fatalf("previous index retained %d: %v", total, err)
	}
	check("", early, active)
	drain()
	check("Pasta")
	assertPopularity(active, 2)
	// Skip an actual backfill write to the new target so real validation rejects it.
	failing := &rebuildFixture{Client: client, omit: active}
	if _, err := application.NewRebuilder(database.Store, failing).Run(ctx); err == nil {
		t.Fatal("incomplete index was accepted")
	}
	current, err := client.AliasTarget(ctx)
	if err != nil || current != target {
		t.Fatalf("failed rebuild changed alias %s: %v", current, err)
	}
	check("Updated Soup", active)
	var completed, failed int
	var snapshot, applied, clock int64
	if err := database.Runtime.QueryRow(ctx, `SELECT
  (SELECT count(*) FROM reindex_runs WHERE status='COMPLETED'),
  (SELECT count(*) FROM reindex_runs WHERE status='FAILED'),
  (SELECT snapshot_watermark FROM reindex_runs WHERE status='COMPLETED'),
  (SELECT applied_watermark FROM reindex_runs WHERE status='COMPLETED'),
  (SELECT watermark FROM projection_clock WHERE id=true)`).Scan(&completed, &failed, &snapshot, &applied, &clock); err != nil || completed != 1 || failed != 1 || snapshot >= applied || applied != clock {
		t.Fatalf("rebuild evidence %d %d %d %d %d: %v", completed, failed, snapshot, applied, clock, err)
	}
	t.Logf("real projection popularity 2/1/3, replay unchanged; snapshot %d caught up to %d; alias changed once and failed validation preserved live index", snapshot, applied)
	// Run the same use case through the normal compiled service command.
	binary := filepath.Join(t.TempDir(), "search-service")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/search-service")
	build.Dir = "../.."
	build.Env = append(os.Environ(), "GOWORK=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build reindex CLI: %v %s", err, output)
	}
	command := exec.CommandContext(ctx, binary, "reindex")
	command.Env = append(os.Environ(), "SEARCH_DATABASE_URL="+database.RuntimeURL, "SEARCH_ELASTICSEARCH_URL="+endpoint)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("reindex CLI: %v %s", err, output)
	}
	cliTarget, err := client.AliasTarget(ctx)
	if err != nil || cliTarget == target {
		t.Fatalf("CLI did not cut over %s: %v", cliTarget, err)
	}
	check("Updated Soup", active)
	check("Pasta")
	t.Log("normal compiled Search reindex command completed and switched a validated alias")

}
