package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOwnerCatalogRace(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant")
	user := testutil.StartUser(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx)
	restaurant := testutil.StartRestaurant(t, ctx, database, user, brokers...)
	gateway := testutil.StartGateway(t, ctx, user, restaurant)
	owner := registerAndLogin(t, gateway, "r02-owner-a@example.test", user.OwnerInvitation)
	other := registerAndLogin(t, gateway, "r02-owner-b@example.test", user.OtherInvitation)
	path := gateway + "/owner/restaurants/" + firstRestaurant
	const foodID = "00000000-0000-4000-8000-000000000610"
	foodPath := path + "/foods/" + foodID
	create := readFixture(t, "owner-food-create-v1.json")
	update := readFixture(t, "owner-food-update-v1.json")

	check := func(method, endpoint, token string, body []byte, want int) {
		t.Helper()
		req, err := mutationRequest(ctx, method, endpoint, token, body)
		if err != nil {
			t.Fatal(err)
		}
		checkJSON(t, req, want, nil)
	}
	check(http.MethodPost, path+"/foods", other.Token, create, http.StatusNotFound)
	check(http.MethodPost, path+"/foods", owner.Token, create, http.StatusCreated)
	check(http.MethodPost, path+"/foods", owner.Token, create, http.StatusCreated)
	check(http.MethodPost, path+"/foods", owner.Token, bytes.ReplaceAll(create, []byte("1300"), []byte("1301")), http.StatusConflict)
	assertCatalogState(t, database.Runtime, foodID, 1, 2, 1, false)
	check(http.MethodPatch, foodPath, other.Token, update, http.StatusNotFound)
	assertCatalogState(t, database.Runtime, foodID, 1, 2, 1, false)

	// A failure at the outbox insert must roll back both the food and menu versions.
	admin, err := pgx.Connect(ctx, database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, `CREATE FUNCTION reject_catalog_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected R02 outbox failure'; END; $$;
		CREATE TRIGGER reject_catalog_event BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_catalog_event()`); err != nil {
		t.Fatal(err)
	}
	check(http.MethodPatch, foodPath, owner.Token, update, http.StatusInternalServerError)
	assertCatalogState(t, database.Runtime, foodID, 1, 2, 1, false)
	if _, err := admin.Exec(ctx, `DROP TRIGGER reject_catalog_event ON outbox_events; DROP FUNCTION reject_catalog_event()`); err != nil {
		t.Fatal(err)
	}
	t.Log("injected outbox insert failure rolled back both food and menu versions")

	// Force both independent request transactions to contend on the owned
	// restaurant row before releasing the barrier. Their version 1 input is identical.
	lock, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err := lock.Exec(ctx, "SELECT id FROM restaurants WHERE id=$1 FOR UPDATE", firstRestaurant); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	statuses := make(chan int, 2)
	var workers sync.WaitGroup
	defer workers.Wait()
	for range 2 {
		workers.Go(func() {
			<-start
			req, err := mutationRequest(ctx, http.MethodPatch, foodPath, owner.Token, update)
			if err != nil {
				statuses <- 0
				return
			}
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				statuses <- 0
				return
			}
			defer response.Body.Close()
			statuses <- response.StatusCode
		})
	}
	close(start)
	barrierCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting int
		err := database.Runtime.QueryRow(barrierCtx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOwnedRestaurant%'").Scan(&waiting)
		if err != nil {
			_ = lock.Rollback(ctx)
			t.Fatal(err)
		}
		if waiting == 2 {
			break
		}
		select {
		case <-barrierCtx.Done():
			_ = lock.Rollback(ctx)
			t.Fatal("both updates did not wait for the restaurant lock")
		case <-ticker.C:
		}
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts := map[int]int{<-statuses: 1}
	counts[<-statuses]++
	if counts[200] != 1 || counts[409] != 1 {
		t.Fatalf("race outcomes: %v", counts)
	}
	assertCatalogState(t, database.Runtime, foodID, 2, 3, 2, false)
	check(http.MethodPatch, path, owner.Token, readFixture(t, "owner-description-update-v1.json"), http.StatusOK)
	check(http.MethodPatch, path, other.Token, readFixture(t, "owner-description-update-v1.json"), http.StatusNotFound)
	check(http.MethodDelete, foodPath, owner.Token, readFixture(t, "owner-food-archive-v1.json"), http.StatusOK)
	assertCatalogState(t, database.Runtime, foodID, 3, 4, 3, true)
	replay, err := mutationRequest(ctx, http.MethodPost, path+"/foods", owner.Token, create)
	if err != nil {
		t.Fatal(err)
	}
	var replayResult struct {
		Version        int64 `json:"version"`
		Archived       bool  `json:"archived"`
		UnitPriceMinor int64 `json:"unitPriceMinor"`
	}
	checkJSON(t, replay, http.StatusCreated, &replayResult)
	if replayResult.Version != 1 || replayResult.Archived || replayResult.UnitPriceMinor != 1300 {
		t.Fatal("create replay did not return its original result")
	}
	assertCatalogState(t, database.Runtime, foodID, 3, 4, 3, true)
	var menu menuResponse
	getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu", "", 200, &menu)
	if len(menu.Items) != 2 || menu.MenuVersion != 4 {
		t.Fatalf("archive not reflected in public menu: %+v", menu)
	}
	var list struct {
		Items []struct {
			FoodID   string `json:"foodId"`
			Archived bool   `json:"archived"`
		} `json:"items"`
	}
	getJSON(t, gateway, "/owner/restaurants/"+firstRestaurant+"/foods", owner.Token, 200, &list)
	found := false
	for _, item := range list.Items {
		if item.FoodID == foodID && item.Archived {
			found = true
		}
	}
	if !found {
		t.Fatal("archive row disappeared from owner listing")
	}
	getJSON(t, gateway, "/owner/restaurants/"+firstRestaurant+"/foods", other.Token, 404, nil)
	var version int64
	var description string
	if err := database.Runtime.QueryRow(ctx, "SELECT version,description FROM restaurants WHERE id=$1", firstRestaurant).Scan(&version, &description); err != nil {
		t.Fatal(err)
	}
	if version != 2 || description != "Updated synthetic restaurant profile" {
		t.Fatalf("profile state: %d %q", version, description)
	}
	rows, err := database.Runtime.Query(ctx, "SELECT event_bytes FROM outbox_events ORDER BY aggregate_id,aggregate_version")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	catalogEvents := make(map[string][]byte)
	var total int
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		envelope, route, err := events.Decode(raw)
		if err != nil || route.Topic != events.RestaurantTopic || envelope.PartitionKey != firstRestaurant {
			t.Fatalf("invalid catalog event: %v", err)
		}
		var payload struct {
			SourceVersion int64 `json:"sourceVersion"`
			Archived      bool  `json:"archived"`
		}
		if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.SourceVersion != envelope.AggregateVersion || payload.Archived != (envelope.EventType == "food-item.archived") {
			t.Fatal("incorrect source version or archive flag")
		}
		catalogEvents[envelope.EventID] = raw
		total++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if total != 4 {
		t.Fatalf("expected four catalog facts, got %d", total)
	}
	verifyCatalogBroker(t, database.Runtime, brokers, catalogEvents)
	t.Log("one creation, one winning update, one profile change, one archive; stale/foreign/replayed commands made no extra writes")
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func mutationRequest(ctx context.Context, method, endpoint, token string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	return req, nil
}

func assertCatalogState(t *testing.T, pool *pgxpool.Pool, id string, wantFood, wantMenu, wantEvents int, wantArchived bool) {
	t.Helper()
	var food, menu, count int
	var archived bool
	err := pool.QueryRow(t.Context(), `SELECT f.version,m.version,f.archived,(SELECT count(*) FROM outbox_events WHERE aggregate_id=f.id) FROM food_items f JOIN menus m ON m.id=f.menu_id WHERE f.id=$1`, id).Scan(&food, &menu, &archived, &count)
	if err != nil {
		t.Fatal(err)
	}
	if food != wantFood || menu != wantMenu || count != wantEvents || archived != wantArchived {
		t.Fatalf("food version=%d menu version=%d events=%d archived=%t", food, menu, count, archived)
	}
}

func verifyCatalogBroker(t *testing.T, pool *pgxpool.Pool, brokers []string, expected map[string][]byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.RestaurantTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Ping(ctx); err != nil {
		t.Fatalf("real Kafka required: %v", err)
	}
	seen := map[string]bool{}
	for len(seen) < len(expected) {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("read catalog events: %v", err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			envelope, _, err := events.Decode(record.Value)
			if err != nil {
				return
			}
			raw, ok := expected[envelope.EventID]
			if !ok {
				return
			}
			if !bytes.Equal(raw, record.Value) || string(record.Key) != firstRestaurant {
				t.Error("catalog broker bytes or key changed")
			}
			seen[envelope.EventID] = true
		})
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == len(expected) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("catalog published markers missing")
		case <-ticker.C:
		}
	}
	t.Logf("Kafka acknowledged %d exact catalog envelopes and all outbox rows marked published", len(seen))
}
