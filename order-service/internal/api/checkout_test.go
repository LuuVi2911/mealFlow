package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestCheckoutIdempotency(t *testing.T) {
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
	var price, fee atomic.Int64
	price.Store(1200)
	fee.Store(450)
	var unavailable atomic.Bool
	var calls atomic.Int32
	menu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if unavailable.Load() {
			http.Error(w, "unavailable", 503)
			return
		}
		var input quotes.RestaurantRequest
		if r.Header.Get("Authorization") != "Bearer fixture-restaurant" || json.NewDecoder(r.Body).Decode(&input) != nil || len(input.Items) != 1 {
			t.Error("invalid menu request")
			http.Error(w, "invalid", 400)
			return
		}
		var result quotes.RestaurantQuote
		if err := json.Unmarshal(menuBytes, &result); err != nil {
			t.Error(err)
			return
		}
		result.Items[0].UnitPriceMinor = price.Load()
		result.SubtotalMinor = result.Items[0].UnitPriceMinor * 2
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(result); err != nil {
			t.Error(err)
		}
	}))
	defer menu.Close()
	route := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-delivery" {
			t.Error("invalid delivery token")
			http.Error(w, "invalid", 401)
			return
		}
		var result domain.RouteQuote
		if err := json.Unmarshal(routeBytes, &result); err != nil {
			t.Error(err)
			return
		}
		result.FeeMinor = fee.Load()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(result); err != nil {
			t.Error(err)
		}
	}))
	defer route.Close()
	client, err := application.NewQuoteClient(menu.URL, "fixture-restaurant", route.URL, "fixture-delivery")
	if err != nil {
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
	other, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.NewRouter(drafts, verifier, database.Store.Ready, application.NewQuotes(drafts, client)))
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	body, err := os.ReadFile("testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	checkoutFixture, err := os.ReadFile("testdata/checkout-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var input struct {
		QuoteID         uuid.UUID `json:"quoteId"`
		ExpectedVersion int64     `json:"expectedVersion"`
	}
	if err := json.Unmarshal(checkoutFixture, &input); err != nil {
		t.Fatal(err)
	}
	newQuote := func() domain.QuoteView {
		t.Helper()
		var draft domain.DraftView
		request(t, gateway, "POST", "/orders", tokens.Valid, body, 201, &draft)
		var quote domain.QuoteView
		request(t, gateway, "POST", "/orders/"+draft.OrderID.String()+"/quote", tokens.Valid, nil, 200, &quote)
		return quote
	}
	first, exact, late, waiting, same, different, changed, stale := newQuote(), newQuote(), newQuote(), newQuote(), newQuote(), newQuote(), newQuote(), newQuote()
	crossA, crossB := newQuote(), newQuote()
	type checkoutResult struct {
		status int
		body   []byte
		err    error
	}
	send := func(quote domain.QuoteView, key, token string, version int64) checkoutResult {
		payload, err := json.Marshal(struct {
			QuoteID         uuid.UUID `json:"quoteId"`
			ExpectedVersion int64     `json:"expectedVersion"`
		}{quote.QuoteID, version})
		if err != nil {
			return checkoutResult{err: err}
		}
		req, err := http.NewRequestWithContext(ctx, "POST", gateway+"/orders/"+quote.OrderID.String()+"/checkout", bytes.NewReader(payload))
		if err != nil {
			return checkoutResult{err: err}
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return checkoutResult{err: err}
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		return checkoutResult{status: resp.StatusCode, body: raw, err: err}
	}
	assertStatus := func(got checkoutResult, want int) {
		t.Helper()
		if got.err != nil || got.status != want {
			t.Fatalf("checkout status %d want %d, %s: %v", got.status, want, got.body, got.err)
		}
	}
	checkCode := func(got checkoutResult, want int, code string) {
		t.Helper()
		assertStatus(got, want)
		var envelope struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(got.body, &envelope); err != nil || envelope.Error.Code != code {
			t.Fatalf("error response %s want %s", got.body, code)
		}
	}
	before := calls.Load()
	assertStatus(send(first, "", tokens.Valid, 1), 400)
	assertStatus(send(first, "foreign", other, 1), 404)
	if calls.Load() != before {
		t.Fatal("unauthorized/malformed checkout made upstream calls")
	}
	// Re-quote supersedes a quote even when the version is unchanged.
	var replacement domain.QuoteView
	request(t, gateway, "POST", "/orders/"+stale.OrderID.String()+"/quote", tokens.Valid, nil, 200, &replacement)
	assertStatus(send(stale, "stale", tokens.Valid, 1), 409)
	// Changed authoritative terms demand new confirmation. Dependency outage stays retryable.
	price.Store(1300)
	checkCode(send(changed, "changed", tokens.Valid, 1), 409, "QUOTE_CHANGED")
	price.Store(1200)
	fee.Store(500)
	checkCode(send(changed, "changed", tokens.Valid, 1), 409, "QUOTE_CHANGED")
	fee.Store(450)
	unavailable.Store(true)
	assertStatus(send(changed, "changed", tokens.Valid, 1), 503)
	unavailable.Store(false)
	// Independent connections hold the order lock until both requests actually wait.
	type attempt struct {
		quote domain.QuoteView
		key   string
	}
	race := func(attempts []attempt, crossAt time.Time, sweep bool) []checkoutResult {
		t.Helper()
		held, err := database.Runtime.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Rollback(ctx)
		for _, attempt := range attempts {
			if _, err := held.Exec(ctx, "SELECT id FROM orders WHERE id=$1 FOR UPDATE", attempt.quote.OrderID); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan checkoutResult, len(attempts))
		for _, attempt := range attempts {
			go func() { done <- send(attempt.quote, attempt.key, tokens.Valid, 1) }()
		}
		deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			var count int
			if err := database.Runtime.QueryRow(deadline, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOwnedOrder%'").Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count == len(attempts) {
				break
			}
			select {
			case <-deadline.Done():
				t.Fatal("checkout did not reach lock barrier")
			case <-ticker.C:
			}
		}
		if !crossAt.IsZero() {
			clock.Store(crossAt.Unix())
		}
		if sweep {
			if _, err := drafts.SweepExpired(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if sweep {
			if _, err := drafts.SweepExpired(ctx); err != nil {
				t.Fatal(err)
			}
		}
		result := make([]checkoutResult, 0, len(attempts))
		for range attempts {
			select {
			case got := <-done:
				result = append(result, got)
			case <-time.After(4 * time.Second):
				t.Fatal("checkout did not finish")
			}
		}
		return result
	}
	equal := race([]attempt{{same, "same-key"}, {same, "same-key"}}, time.Time{}, false)
	assertStatus(equal[0], 200)
	assertStatus(equal[1], 200)
	if !bytes.Equal(equal[0].body, equal[1].body) {
		t.Fatal("same-key race changed saved response")
	}
	competing := race([]attempt{{different, "different-1"}, {different, "different-2"}}, time.Time{}, false)
	a, b := competing[0].status, competing[1].status
	if !((a == 200 && b == 409) || (a == 409 && b == 200)) {
		t.Fatalf("different-key race statuses %d %d", a, b)
	}
	cross := race([]attempt{{crossA, "cross-order"}, {crossB, "cross-order"}}, time.Time{}, false)
	a, b = cross[0].status, cross[1].status
	if !((a == 200 && b == 409) || (a == 409 && b == 200)) {
		t.Fatalf("cross-order key race statuses %d %d", a, b)
	}
	var crossSnapshots, crossResults, crossPayments, crossDrafts int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_snapshots WHERE order_id IN ($1,$2)),(SELECT count(*) FROM command_results WHERE order_id IN ($1,$2)),(SELECT count(*) FROM outbox_events WHERE aggregate_id IN ($1,$2) AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'),(SELECT count(*) FROM orders WHERE id IN ($1,$2) AND status='DRAFT' AND version=1)`, crossA.OrderID, crossB.OrderID).Scan(&crossSnapshots, &crossResults, &crossPayments, &crossDrafts); err != nil {
		t.Fatal(err)
	}
	if crossSnapshots != 1 || crossResults != 1 || crossPayments != 1 || crossDrafts != 1 {
		t.Fatal("cross-order losing key left durable effects")
	}
	clock.Store(now.Add(299 * time.Second).Unix())
	committed := send(first, "stable", tokens.Valid, 1)
	assertStatus(committed, 200)
	var accepted struct {
		OrderID          uuid.UUID     `json:"orderId"`
		Status           domain.Status `json:"status"`
		Version          int64         `json:"version"`
		PaymentAttemptID uuid.UUID     `json:"paymentAttemptId"`
	}
	if err := json.Unmarshal(committed.body, &accepted); err != nil || accepted.OrderID != first.OrderID || accepted.Status != domain.PaymentPending || accepted.Version != 2 || accepted.PaymentAttemptID == uuid.Nil {
		t.Fatalf("checkout response %s", committed.body)
	}
	checkCode(race([]attempt{{waiting, "waiting"}}, now.Add(300*time.Second), false)[0], 410, "DRAFT_EXPIRED")
	checkCode(send(exact, "exact", tokens.Valid, 1), 410, "DRAFT_EXPIRED")
	clock.Store(now.Add(301 * time.Second).Unix())
	checkCode(send(late, "late", tokens.Valid, 1), 410, "DRAFT_EXPIRED")
	workerRace := newQuote()
	clock.Store(now.Add(600 * time.Second).Unix())
	checkCode(race([]attempt{{workerRace, "worker-race"}}, now.Add(601*time.Second), true)[0], 410, "DRAFT_EXPIRED")
	price.Store(2000)
	fee.Store(900)
	unavailable.Store(true)
	before = calls.Load()
	replay := send(first, "stable", tokens.Valid, 1)
	assertStatus(replay, 200)
	if !bytes.Equal(committed.body, replay.body) || calls.Load() != before {
		t.Fatal("committed checkout did not replay before dependency/deadline")
	}
	assertStatus(send(first, "stable", tokens.Valid, 2), 409)
	assertStatus(send(first, "new-key", tokens.Valid, 1), 409)
	assertStatus(send(first, "stable", other, 1), 404)
	// Same customer may not reuse a committed key on a different order.
	assertStatus(send(changed, "stable", tokens.Valid, 1), 409)
	var total, unit int64
	var note, instructions string
	if err := database.Runtime.QueryRow(ctx, `SELECT s.total_minor,i.unit_price_minor,i.note,s.delivery_instructions FROM order_snapshots s JOIN order_items i ON i.order_id=s.order_id WHERE s.order_id=$1`, first.OrderID).Scan(&total, &unit, &note, &instructions); err != nil {
		t.Fatal(err)
	}
	if total != 2850 || unit != 1200 || note != "No onions" || instructions != "Ring once" {
		t.Fatalf("snapshot changed: %d %d %q %q", total, unit, note, instructions)
	}
	for _, q := range []domain.QuoteView{first, same, different, exact, late, waiting, changed, stale, workerRace} {
		var status string
		var snapshots, results, payments, expiryFacts int
		var version int64
		if err := database.Runtime.QueryRow(ctx, `SELECT status,version,(SELECT count(*) FROM order_snapshots WHERE order_id=o.id),(SELECT count(*) FROM command_results WHERE order_id=o.id),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.draft-expired') FROM orders o WHERE id=$1`, q.OrderID).Scan(&status, &version, &snapshots, &results, &payments, &expiryFacts); err != nil {
			t.Fatal(err)
		}
		switch q.OrderID {
		case first.OrderID, same.OrderID, different.OrderID:
			if status != "PAYMENT_PENDING" || snapshots != 1 || results != 1 || payments != 1 || expiryFacts != 0 {
				t.Fatalf("committed counts %s %d %d %d %d", status, snapshots, results, payments, expiryFacts)
			}
		case exact.OrderID, late.OrderID, waiting.OrderID, workerRace.OrderID:
			if status != "EXPIRED" || snapshots != 0 || results != 0 || payments != 0 || expiryFacts != 1 {
				t.Fatalf("expired counts %s %d %d %d %d", status, snapshots, results, payments, expiryFacts)
			}
		default:
			if snapshots != 0 || results != 0 || payments != 0 {
				t.Fatal("invalid checkout started payment")
			}
		}
		t.Logf("checkout actor=%s order=%s status=%s version=%d snapshots=%d command_results=%d payments=%d expiry_facts=%d",
			tokens.Subject, q.OrderID, status, version, snapshots, results, payments, expiryFacts)
	}
	rows, err := database.Runtime.Query(ctx, "SELECT event_id,event_bytes FROM outbox_events")
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string][]byte{}
	var paymentEvents int
	for rows.Next() {
		var id uuid.UUID
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		envelope, _, err := events.Decode(raw)
		if err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if envelope.EventType == "order.payment-requested" {
			paymentEvents++
			var payload struct {
				AmountMinor int64     `json:"amountMinor"`
				Currency    string    `json:"currency"`
				AttemptID   uuid.UUID `json:"attemptId"`
			}
			if err := json.Unmarshal(envelope.Payload, &payload); err != nil || payload.AmountMinor != 2850 || payload.Currency != "EUR" || payload.AttemptID == uuid.Nil {
				rows.Close()
				t.Fatal("invalid payment terms")
			}
		}
		expected[id.String()] = raw
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if paymentEvents != 4 {
		t.Fatalf("payment event count %d", paymentEvents)
	}
	verifyDraftPublication(t, database.Store, database.Runtime, testutil.KafkaBrokers(t, ctx), expected)
	t.Log("exact 299/300/301 deadlines, waiting row lock, same and different key races, immutable terms, changed price, replay and four unique payment events, cross-order key contention and worker race verified")
}
