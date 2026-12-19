package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	delivery "github.com/LuuVi2911/mealFlow/contracts/delivery/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestFrozenDeliveryDetails(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	drafts := application.NewDrafts(database.Store, func(context.Context, *db.Queries) (time.Time, error) {
		return time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC), nil
	})
	fixtureServer := func(file string) *httptest.Server {
		t.Helper()
		body, err := os.ReadFile("testdata/" + file)
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(body); err != nil {
				t.Error(err)
			}
		}))
	}
	menu := fixtureServer("quote-menu-v1.json")
	defer menu.Close()
	route := fixtureServer("quote-route-v1.json")
	defer route.Close()
	client, err := application.NewQuoteClient(menu.URL, "fixture-restaurant", route.URL, "fixture-delivery")
	if err != nil {
		t.Fatal(err)
	}
	quotes := application.NewQuotes(drafts, client)
	body, err := os.ReadFile("testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var data domain.DraftData
	if err := json.Unmarshal(body, &data); err != nil {
		t.Fatal(err)
	}
	actor := application.RequestIdentity{CustomerID: uuid.New(), RequestID: "details-request", CorrelationID: "details-corr"}
	draft, err := drafts.Create(ctx, actor, data)
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.Quote(ctx, actor, draft.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := quotes.Checkout(ctx, actor, draft.OrderID, "details-checkout", domain.CheckoutRequest{QuoteID: quote.QuoteID, ExpectedVersion: quote.DraftVersion}); err != nil {
		t.Fatal(err)
	}
	var ref uuid.UUID
	if err := database.Runtime.QueryRow(ctx, "SELECT delivery_ref FROM order_snapshots WHERE order_id=$1", draft.OrderID).Scan(&ref); err != nil {
		t.Fatal(err)
	}
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(drafts, verifier, database.Store.Ready, quotes)
	if err := api.RegisterDeliveryDetails(router, database.Store, "fixture-delivery-details-token"); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(router)
	defer server.Close()
	path := "/internal/orders/" + draft.OrderID.String() + "/delivery-details?deliveryRef=" + ref.String()
	request(t, server.URL, "GET", path, "", nil, 401, nil)
	request(t, server.URL, "GET", path, tokens.Valid, nil, 401, nil)
	request(t, server.URL, "GET", path, "wrong-token", nil, 401, nil)
	request(t, server.URL, "GET", "/internal/orders/"+draft.OrderID.String()+"/delivery-details?deliveryRef="+uuid.NewString(), "fixture-delivery-details-token", nil, 404, nil)
	request(t, server.URL, "GET", "/internal/orders/"+draft.OrderID.String()+"/delivery-details", "fixture-delivery-details-token", nil, 400, nil)
	var result delivery.Details
	request(t, server.URL, "GET", path, "fixture-delivery-details-token", nil, 200, &result)
	if result.OrderID != draft.OrderID || result.DeliveryRef != ref || result.DestinationID != "HOME_02" || result.Instructions != "Ring once" {
		t.Fatalf("unexpected frozen details %+v", result)
	}
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	request(t, gateway, "GET", path, tokens.Valid, nil, 404, nil)
	// Verify the exact JSON contract permits no customer ID, prices or kitchen notes.
	var fields map[string]json.RawMessage
	request(t, server.URL, "GET", path, "fixture-delivery-details-token", nil, 200, &fields)
	if len(fields) != 4 {
		t.Fatalf("unexpected private details fields %v", fields)
	}
	t.Log("frozen delivery details scoped by internal Delivery token and opaque reference, four fields only, Gateway denial")
}
