package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/api"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
)

func TestQuoteConsistency(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant")
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := repository.SeedCatalog(ctx, database.Runtime); err != nil {
		t.Fatal(err)
	}
	// Supply an isolated option fixture through the real catalog table.
	if _, err := database.Runtime.Exec(ctx, `UPDATE food_items SET options='[{"optionId":"opt-sauce","name":"Extra sauce"}]'::jsonb WHERE id=$1`, firstFood); err != nil {
		t.Fatal(err)
	}
	keys, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(keys.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	const serviceToken = "synthetic-r03-order-token"
	var clock atomic.Int64
	open := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	clock.Store(open.Unix())
	router, err := api.NewRouter(repository.New(database.Runtime), verifier, serviceToken, func() time.Time { return time.Unix(clock.Load(), 0).UTC() }, application.NewKitchen(repository.New(database.Runtime), nil))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(router)
	defer server.Close()
	path := server.URL + "/internal/restaurants/" + firstRestaurant + "/quote"
	raw, err := os.ReadFile("../../../contracts/quotes/v1/testdata/restaurant-request.json")
	if err != nil {
		t.Fatal(err)
	}
	responseFixture, err := os.ReadFile("../../../contracts/quotes/v1/testdata/restaurant-response.json")
	if err != nil {
		t.Fatal(err)
	}
	var expected quotes.RestaurantQuote
	if err := json.Unmarshal(responseFixture, &expected); err != nil {
		t.Fatal(err)
	}
	call := func(body []byte, token string, want int) quotes.RestaurantQuote {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		if token != "" {
			request.Header.Set("Authorization", "Bearer "+token)
		}
		client := &http.Client{Timeout: 2 * time.Second}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != want {
			t.Fatalf("quote status %d, want %d", response.StatusCode, want)
		}
		var quote quotes.RestaurantQuote
		if want == 200 {
			if err := json.NewDecoder(response.Body).Decode(&quote); err != nil {
				t.Fatal(err)
			}
		}
		return quote
	}
	baseline := catalogSnapshot(t, database.Runtime)
	if got := call(raw, serviceToken, 200); !reflect.DeepEqual(got, expected) {
		t.Fatalf("quote %#v differs from shared fixture %#v", got, expected)
	}
	call(raw, "", 401)
	call(raw, keys.Valid, 401)
	for _, tc := range []struct {
		name string
		at   time.Time
		want int
	}{
		{"opening equality", time.Date(2026, 12, 18, 7, 0, 0, 0, time.UTC), 200},
		{"before open", time.Date(2026, 12, 18, 6, 59, 59, 0, time.UTC), 422},
		{"closing equality", time.Date(2026, 12, 18, 19, 0, 0, 0, time.UTC), 422},
		{"summer time zone", time.Date(2026, 6, 18, 12, 0, 0, 0, time.UTC), 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock.Store(tc.at.Unix())
			got := call(raw, serviceToken, tc.want)
			if tc.name == "summer time zone" && !got.ValidUntil.Equal(time.Date(2026, 6, 18, 18, 0, 0, 0, time.UTC)) {
				t.Fatal("wrong summer closing instant")
			}
		})
	}
	clock.Store(open.Unix())
	for _, tc := range []struct {
		name, old, replacement string
		want                   int
	}{
		{"unavailable", secondFood, "00000000-0000-4000-8000-000000000603", 422},
		{"archived", secondFood, "00000000-0000-4000-8000-000000000604", 422},
		{"foreign", secondFood, "00000000-0000-4000-8000-000000000605", 422},
		{"quantity zero", `"quantity":2`, `"quantity":0`, 422},
		{"unknown option", "opt-sauce", "opt-unknown", 422},
		{"client price", `"quantity":2`, `"quantity":2,"unitPriceMinor":1`, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call(bytes.Replace(raw, []byte(tc.old), []byte(tc.replacement), 1), serviceToken, tc.want)
		})
	}
	if after := catalogSnapshot(t, database.Runtime); after != baseline {
		t.Fatal("quote mutated catalog")
	}
	var count int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events").Scan(&count); err != nil || count != 0 {
		t.Fatal("quote emitted event")
	}

	// A writer holds locks and has updated item/menu in one uncommitted transaction.
	// A read-only consistent quote must still return the old terms promptly.
	tx, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "UPDATE food_items SET unit_price_minor=1300,version=2 WHERE id=$1", firstFood); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE menus SET version=2 WHERE restaurant_id=$1", firstRestaurant); err != nil {
		t.Fatal(err)
	}
	if got := call(raw, serviceToken, 200); !reflect.DeepEqual(got, expected) {
		t.Fatal("quote observed mixed uncommitted terms")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := call(raw, serviceToken, 200); got.MenuVersion != 2 || got.SubtotalMinor != 3800 || got.Items[0].FoodVersion != 2 {
		t.Fatalf("quote did not see committed new terms: %+v", got)
	}

	// Mixed currencies or overflowing prices are invalid business input.
	for _, tc := range []struct{ name, sql string }{
		{"mixed currencies", "UPDATE food_items SET currency='USD' WHERE id=$1"},
		{"overflow", "UPDATE food_items SET currency='EUR',unit_price_minor=9223372036854775807 WHERE id=$1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := database.Runtime.Exec(ctx, tc.sql, firstFood); err != nil {
				t.Fatal(err)
			}
			before := catalogSnapshot(t, database.Runtime)
			call(raw, serviceToken, 422)
			if catalogSnapshot(t, database.Runtime) != before {
				t.Fatal("invalid quote modified state")
			}
		})
	}
	t.Log("authoritative two-food quote, options, timezone boundaries, whole-quote rejection, no writes, and nonblocking consistent read passed")
}
