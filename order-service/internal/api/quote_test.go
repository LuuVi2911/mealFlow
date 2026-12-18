package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestDraftQuote(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.Unix())
	drafts := application.NewDrafts(database.Store, func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil })
	menuBytes, err := os.ReadFile("testdata/quote-menu-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	routeBytes, err := os.ReadFile("testdata/quote-route-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var sourceLimit atomic.Int64
	sourceLimit.Store(now.Add(7 * time.Hour).Unix())
	var menuCalls, routeCalls atomic.Int32
	menu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		menuCalls.Add(1)
		var input quotes.RestaurantRequest
		if r.Method != "POST" || r.URL.Path != "/internal/restaurants/00000000-0000-4000-8000-000000000301/quote" || r.Header.Get("Authorization") != "Bearer fake-restaurant-token" || json.NewDecoder(r.Body).Decode(&input) != nil || len(input.Items) != 1 || input.Items[0].Quantity != 2 || input.Items[0].FoodID.String() != "00000000-0000-4000-8000-000000000601" {
			t.Error("unexpected restaurant quote request")
			http.Error(w, "bad request", 400)
			return
		}
		var response quotes.RestaurantQuote
		if err := json.Unmarshal(menuBytes, &response); err != nil {
			t.Error(err)
			http.Error(w, "bad fixture", 500)
			return
		}
		response.ValidUntil = time.Unix(sourceLimit.Load(), 0).UTC()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	defer menu.Close()
	entered, release := make(chan struct{}, 1), make(chan struct{}, 1)
	var hold atomic.Bool
	var routeFailure atomic.Int32
	route := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routeCalls.Add(1)
		var input struct {
			PickupID      string `json:"pickupId"`
			DestinationID string `json:"destinationId"`
		}
		if r.Method != "POST" || r.URL.Path != "/internal/delivery/quote" || r.Header.Get("Authorization") != "Bearer fake-delivery-token" || json.NewDecoder(r.Body).Decode(&input) != nil || input.PickupID != "REST_01" || input.DestinationID != "HOME_02" {
			t.Error("unexpected delivery quote request")
			http.Error(w, "bad request", 400)
			return
		}
		if hold.Load() {
			select {
			case entered <- struct{}{}:
			case <-r.Context().Done():
				return
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		switch routeFailure.Load() {
		case 1:
			http.Error(w, "unavailable", 503)
			return
		case 2:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(422)
			_, _ = w.Write([]byte(`{"error":{"code":"OUTSIDE_DELIVERY_ZONE"}}`))
			return
		case 3:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"currency":"EUR","estimatedMinutes":15,"routeVersion":1,"pickupZone":"A","destinationZone":"B"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(routeBytes); err != nil {
			t.Error(err)
		}
	}))
	defer route.Close()
	client, err := application.NewQuoteClient(menu.URL, "fake-restaurant-token", route.URL, "fake-delivery-token")
	if err != nil {
		t.Fatal(err)
	}
	assembler := application.NewQuotes(drafts, client)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.NewRouter(drafts, verifier, database.Store.Ready, assembler))
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	body, err := os.ReadFile("testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	create := func(data []byte) domain.DraftView {
		t.Helper()
		var draft domain.DraftView
		request(t, gateway, "POST", "/orders", tokens.Valid, data, 201, &draft)
		return draft
	}
	first := create(body)
	path := "/orders/" + first.OrderID.String() + "/quote"
	request(t, gateway, "POST", path, other, nil, 404, nil)
	incomplete := create([]byte(`{}`))
	request(t, gateway, "POST", "/orders/"+incomplete.OrderID.String()+"/quote", tokens.Valid, nil, 422, nil)
	request(t, gateway, "POST", path, tokens.Valid, []byte(`{"totalMinor":1}`), 400, nil)
	if menuCalls.Load() != 0 || routeCalls.Load() != 0 {
		t.Fatal("unauthorized or invalid request called dependencies")
	}
	var firstQuote domain.QuoteView
	request(t, gateway, "POST", path, tokens.Valid, nil, 200, &firstQuote)
	if firstQuote.OrderID != first.OrderID || firstQuote.QuoteID == uuid.Nil || firstQuote.DraftVersion != 1 || firstQuote.SubtotalMinor != 2400 || firstQuote.DeliveryFeeMinor != 450 || firstQuote.TotalMinor != 2850 || firstQuote.Currency != "EUR" || firstQuote.RouteVersion != 1 || firstQuote.EstimatedMinutes != 15 || !firstQuote.ValidUntil.Equal(first.ExpiresAt) {
		t.Fatalf("unexpected quote %+v", firstQuote)
	}
	var current uuid.UUID
	var fingerprint []byte
	var storedVersion int64
	if err := database.Runtime.QueryRow(ctx, `SELECT o.current_quote_id,q.terms_fingerprint,q.draft_version FROM orders o JOIN order_quotes q ON q.id=o.current_quote_id WHERE o.id=$1`, first.OrderID).Scan(&current, &fingerprint, &storedVersion); err != nil {
		t.Fatal(err)
	}
	if current != firstQuote.QuoteID || len(fingerprint) != 32 || storedVersion != 1 {
		t.Fatal("missing quote persistence")
	}
	sourceLimit.Store(now.Add(2 * time.Minute).Unix())
	var secondQuote domain.QuoteView
	request(t, gateway, "POST", path, tokens.Valid, nil, 200, &secondQuote)
	if secondQuote.QuoteID == firstQuote.QuoteID || !secondQuote.ValidUntil.Equal(now.Add(2*time.Minute)) {
		t.Fatalf("requote %+v", secondQuote)
	}
	var secondFingerprint []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT terms_fingerprint FROM order_quotes WHERE id=$1", secondQuote.QuoteID).Scan(&secondFingerprint); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(fingerprint, secondFingerprint) {
		t.Fatal("validity change altered checkout terms fingerprint")
	}
	sourceLimit.Store(now.Unix())
	request(t, gateway, "POST", path, tokens.Valid, nil, 409, nil)
	sourceLimit.Store(now.Add(2 * time.Minute).Unix())
	routeFailure.Store(1)
	request(t, gateway, "POST", path, tokens.Valid, nil, 503, nil)
	routeFailure.Store(2)
	var rejection struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	request(t, gateway, "POST", path, tokens.Valid, nil, 422, &rejection)
	if rejection.Error.Code != "OUTSIDE_DELIVERY_ZONE" {
		t.Fatal("wrong route business rejection")
	}
	routeFailure.Store(3)
	request(t, gateway, "POST", path, tokens.Valid, nil, 503, nil)
	routeFailure.Store(0)
	var deadline time.Time
	if err := database.Runtime.QueryRow(ctx, "SELECT expires_at,current_quote_id FROM orders WHERE id=$1", first.OrderID).Scan(&deadline, &current); err != nil {
		t.Fatal(err)
	}
	if !deadline.Equal(first.ExpiresAt) || current != secondQuote.QuoteID {
		t.Fatal("failed quote mutated draft")
	}
	// The request is held inside Delivery while a separate connection edits the draft.
	hold.Store(true)
	startQuote := func(path string) <-chan int {
		response := make(chan int, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "POST", gateway+path, nil)
			if err != nil {
				response <- 0
				return
			}
			req.Header.Set("Authorization", "Bearer "+tokens.Valid)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				response <- 0
				return
			}
			defer resp.Body.Close()
			response <- resp.StatusCode
		}()
		return response
	}
	response := startQuote(path)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("quote did not reach delivery")
	}
	var edited domain.DraftView
	request(t, gateway, "PATCH", "/orders/"+first.OrderID.String(), tokens.Valid, []byte(`{"expectedVersion":1,"delivery":{"method":"HOME_DELIVERY","destinationId":"HOME_01"}}`), 200, &edited)
	release <- struct{}{}
	select {
	case status := <-response:
		if status != 409 {
			t.Fatalf("stale quote status %d", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quote did not finish")
	}
	if edited.Version != 2 || !edited.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatal("edit changed deadline or wrong version")
	}
	var quoteCount, paymentCount int
	var absent bool
	if err := database.Runtime.QueryRow(ctx, "SELECT current_quote_id IS NULL FROM orders WHERE id=$1", first.OrderID).Scan(&absent); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM order_quotes WHERE order_id=$1", first.OrderID).Scan(&quoteCount); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'").Scan(&paymentCount); err != nil {
		t.Fatal(err)
	}
	if !absent || quoteCount != 2 || paymentCount != 0 {
		t.Fatalf("stale quote effects: absent=%v count=%d payment=%d", absent, quoteCount, paymentCount)
	}
	// A separate draft crosses its deadline while the route response is paused.
	waiting := create(body)
	sourceLimit.Store(now.Add(7 * time.Hour).Unix())
	response = startQuote("/orders/" + waiting.OrderID.String() + "/quote")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("expiring quote did not reach delivery")
	}
	clock.Store(now.Add(5 * time.Minute).Unix())
	release <- struct{}{}
	select {
	case status := <-response:
		if status != 410 {
			t.Fatalf("expired quote returned %d", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expiring quote did not finish")
	}
	request(t, gateway, "POST", "/orders/"+waiting.OrderID.String()+"/quote", tokens.Valid, nil, 410, nil)
	var status string
	var expirationEvents int
	if err := database.Runtime.QueryRow(ctx, `SELECT status,current_quote_id IS NULL,(SELECT count(*) FROM order_quotes WHERE order_id=orders.id) FROM orders WHERE id=$1`, waiting.OrderID).Scan(&status, &absent, &quoteCount); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.draft-expired'`, waiting.OrderID).Scan(&expirationEvents); err != nil {
		t.Fatal(err)
	}
	if status != "EXPIRED" || !absent || quoteCount != 0 || expirationEvents != 1 {
		t.Fatal("expiry did not win once with no quote")
	}
	request(t, gateway, "POST", path, tokens.Valid, nil, 410, nil)
	t.Log("authoritative total 2850, draft/source deadlines, owner denial, successful requote, dependency outage, delayed quote edit race and no payment passed")
}
