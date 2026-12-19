package application_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/api"
	"github.com/LuuVi2911/mealFlow/search-service/internal/application"
	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/elasticsearch"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/search-service/internal/testutil"
	"github.com/google/uuid"
)

type cancelAfterIndex struct {
	client *elasticsearch.Client
	cancel context.CancelFunc
}

func (c cancelAfterIndex) Index(ctx context.Context, doc domain.SearchDocument) error {
	if err := c.client.Index(ctx, doc); err != nil {
		return err
	}
	c.cancel()
	return nil
}

func TestSearchIndexRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	es, endpoint := testutil.Elasticsearch(t, ctx)
	client, err := elasticsearch.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	catalog := application.NewCatalog(database.Store)
	worker := application.NewIndexer(database.Store, client)
	restaurant, category, archive, active, second := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	offset := int64(0)
	send := func(kind string, id uuid.UUID, version int64, payload any) {
		t.Helper()
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "restaurant-service", AggregateID: id.String(), AggregateVersion: version, PartitionKey: restaurant.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: body})
		if err != nil {
			t.Fatal(err)
		}
		offset++
		if err := catalog.Consume(ctx, domain.BrokerRecord{Topic: events.RestaurantTopic, Offset: offset, Key: []byte(restaurant.String()), Value: raw}); err != nil {
			t.Fatal(err)
		}
	}
	food := func(id uuid.UUID, version int64, archived bool, name string, price int64) {
		t.Helper()
		kind := "food-item.updated"
		if archived {
			kind = "food-item.archived"
		}
		send(kind, id, version, domain.FoodFact{RestaurantID: restaurant, FoodID: id, SourceVersion: version, Archived: archived, Snapshot: domain.FoodSnapshot{Name: name, Description: "Fresh tomato basil", UnitPriceMinor: price, Currency: "EUR", Available: !archived, CategoryID: category}})
	}
	send("restaurant.profile-updated", restaurant, 1, domain.RestaurantFact{RestaurantID: restaurant, SourceVersion: 1, Snapshot: domain.RestaurantSnapshot{Name: "Demo Kitchen", Description: "Local cafe", PickupID: "REST_01", Zone: "A"}})
	food(archive, 3, false, "Tomato Soup", 1000)
	food(archive, 5, true, "Tomato Soup", 1000)
	food(archive, 4, false, "Tomato Soup", 1000)
	testutil.MigrateTo(t, database.MigrationURL, 1)
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM indexing_jobs WHERE status='PENDING' AND lease_token IS NULL").Scan(&before); err != nil || before != 2 {
		t.Fatalf("migration preserved jobs %d: %v", before, err)
	}
	// Deliver the newest document first, then let the ordinary worker process all jobs.
	var raw []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT document FROM indexing_jobs WHERE food_id=$1 AND document_version=2", archive).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var tombstone domain.SearchDocument
	if err := json.Unmarshal(raw, &tombstone); err != nil {
		t.Fatal(err)
	}
	if err := client.Index(ctx, tombstone); err != nil {
		t.Fatal(err)
	}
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
	gatewayURL := ""
	check := func(query string, want ...uuid.UUID) elasticsearch.Page {
		t.Helper()
		var code int
		var body []byte
		if gatewayURL == "" {
			request := httptest.NewRequest(http.MethodGet, "/search?"+query, nil)
			response := httptest.NewRecorder()
			api.NewSearch(client).ServeHTTP(response, request)
			code, body = response.Code, response.Body.Bytes()
		} else {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, gatewayURL+"/search?"+query, nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := (&http.Client{Timeout: 10 * time.Second}).Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			code = response.StatusCode
			body, err = io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
		}
		if code != http.StatusOK {
			t.Fatalf("search status %d: %s", code, body)
		}
		var page elasticsearch.Page
		if err := json.Unmarshal(body, &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Items) != len(want) {
			t.Fatalf("got %+v, want %v", page.Items, want)
		}
		for i, id := range want {
			if page.Items[i].FoodID != id {
				t.Fatalf("got %s, want %s", page.Items[i].FoodID, id)
			}
		}
		return page
	}
	check("q=Tomato+Soup")
	stopTimeout := 10 * time.Second
	if err := es.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	food(active, 1, false, "Tomato Soup", 1200)
	claimed, err := worker.RunOnce(ctx)
	if err != nil || !claimed {
		t.Fatalf("outage claim %t: %v", claimed, err)
	}
	var status string
	var attempts, failures int
	if err := database.Runtime.QueryRow(ctx, "SELECT status,attempts,(SELECT count(*) FROM indexing_failures WHERE job_id=j.id) FROM indexing_jobs j WHERE food_id=$1", active).Scan(&status, &attempts, &failures); err != nil || status != "PENDING" || attempts != 1 || failures != 1 {
		t.Fatalf("outage state %s %d %d %v", status, attempts, failures, err)
	}
	if err := es.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Docker may assign a different ephemeral host port on restart. Restart
	// the indexing process with the current endpoint and the same durable DB.
	restarted, err := es.PortEndpoint(ctx, "9200/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	client, err = elasticsearch.New(restarted)
	if err != nil {
		t.Fatal(err)
	}
	worker = application.NewIndexer(database.Store, client)
	drain()
	food(second, 1, false, "Basil Pasta", 1800)
	drain()
	food(active, 2, false, "Tomato Soup", 1200)
	interrupted, cancelWrite := context.WithCancel(ctx)
	crashWorker := application.NewIndexer(database.Store, cancelAfterIndex{client: client, cancel: cancelWrite})
	claimed, err = crashWorker.RunOnce(interrupted)
	cancelWrite()
	if !claimed || err == nil {
		t.Fatalf("expected interruption after Elasticsearch write: %t %v", claimed, err)
	}
	var leaseStatus string
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM indexing_jobs WHERE food_id=$1 AND document_version=2", active).Scan(&leaseStatus); err != nil || leaseStatus != "LEASED" {
		t.Fatalf("durable crash lease %s: %v", leaseStatus, err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		claimed, err = worker.RunOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if claimed {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}

	upstream := httptest.NewServer(api.NewSearch(client))
	t.Cleanup(upstream.Close)
	public, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	gatewayURL = testutil.StartGateway(t, ctx, upstream.URL, public)
	check("q=Tomato+Soup", active)
	check("q=Tomto+Soup", active)
	check("q=fresh+tomato&maxPriceMinor=1300&restaurantId="+restaurant.String()+"&categoryId="+category.String()+"&pickupZone=A", active)
	check("q=Basil+Pasta", second)
	first, other := active, second
	if first.String() > other.String() {
		first, other = other, first
	}
	page := check("limit=1", first)
	if page.NextCursor == "" {
		t.Fatal("missing cursor")
	}
	check("limit=1&cursor="+page.NextCursor, other)
	var pending int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM indexing_jobs WHERE status<>'DONE'").Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("pending jobs %d: %v", pending, err)
	}
	t.Log("real Elasticsearch tombstone, delayed version, outage and retry, exact/fuzzy/filtered queries and stable pagination")
}
