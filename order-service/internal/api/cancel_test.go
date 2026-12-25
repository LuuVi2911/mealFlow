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
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCancelAuthorizationRace(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.Unix())
	clockFn := func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil }
	drafts := application.NewDrafts(database.Store, clockFn)
	fixtureServer := func(file, token string) *httptest.Server {
		t.Helper()
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				http.Error(w, "unauthorized", 401)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(body); err != nil {
				t.Error(err)
			}
		}))
	}
	menu := fixtureServer("testdata/quote-menu-v1.json", "fixture-restaurant")
	defer menu.Close()
	route := fixtureServer("testdata/quote-route-v1.json", "fixture-delivery")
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
	foreign, err := tokens.Issue(uuid.NewString(), auth.Customer)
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
	create := func() domain.DraftView {
		t.Helper()
		var draft domain.DraftView
		request(t, gateway, "POST", "/orders", tokens.Valid, body, 201, &draft)
		return draft
	}
	pending := func() domain.CheckoutView {
		t.Helper()
		draft := create()
		var quote domain.QuoteView
		request(t, gateway, "POST", "/orders/"+draft.OrderID.String()+"/quote", tokens.Valid, nil, 200, &quote)
		raw, err := json.Marshal(domain.CheckoutRequest{QuoteID: quote.QuoteID, ExpectedVersion: quote.DraftVersion})
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, "POST", gateway+"/orders/"+draft.OrderID.String()+"/checkout", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tokens.Valid)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", uuid.NewString())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var result domain.CheckoutView
		if resp.StatusCode != 200 {
			t.Fatalf("checkout returned %d", resp.StatusCode)
		}
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	cancelWins, approvalWins, decline, mismatch := pending(), pending(), pending(), pending()
	liveDraft, expiredDraft := create(), create()
	request(t, gateway, "POST", "/orders/"+liveDraft.OrderID.String()+"/cancel", foreign, nil, 404, nil)
	var cancellation domain.OrderSummary
	request(t, gateway, "POST", "/orders/"+liveDraft.OrderID.String()+"/cancel", tokens.Valid, nil, 200, &cancellation)
	if cancellation.Status != domain.Cancelled {
		t.Fatal("live draft cancellation failed")
	}
	broker := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.PaymentTopic)
	producer, err := messaging.NewKafkaClient(broker)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	workflow := application.NewWorkflow(drafts)
	inbox, err := application.NewInbox(database.Store, messaging.WorkflowGroup, workflow.Handle, application.DefaultReplayPolicy(), clockFn)
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- messaging.RunWorkflow(workerCtx, broker, []string{events.PaymentTopic}, inbox.Consume) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	outcome := func(order domain.CheckoutView, eventType string, amount int64, currency string, attempt uuid.UUID) events.Envelope {
		t.Helper()
		var requestBytes []byte
		if err := database.Runtime.QueryRow(ctx, `SELECT event_bytes FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'`, order.OrderID).Scan(&requestBytes); err != nil {
			t.Fatal(err)
		}
		original, _, err := events.Decode(requestBytes)
		if err != nil {
			t.Fatal(err)
		}
		paymentID := uuid.NewString()
		code := "APPROVED"
		if eventType == "payment.failed" {
			code = "DECLINED"
		}
		payload, err := json.Marshal(map[string]any{"paymentId": paymentID, "attemptId": attempt, "amountMinor": amount, "currency": currency, "resultCode": code})
		if err != nil {
			t.Fatal(err)
		}
		return events.Envelope{EventID: uuid.NewString(), EventType: eventType, EventVersion: 1, OccurredAt: now, Producer: "payment-service", AggregateID: paymentID, AggregateVersion: 1, OrderID: order.OrderID.String(), PartitionKey: order.OrderID.String(), CorrelationID: original.CorrelationID, CausationID: original.EventID, Payload: payload}
	}
	publish := func(event events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.PaymentTopic, Key: []byte(event.OrderID), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	waitFor := func(label string, check func(context.Context) (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			ready, err := check(deadline)
			if err != nil {
				t.Fatal(err)
			}
			if ready {
				return
			}
			select {
			case <-deadline.Done():
				t.Fatalf("timed out waiting for %s", label)
			case <-ticker.C:
			}
		}
	}
	receipt := func(event events.Envelope) {
		t.Helper()
		waitFor("durable payment receipt", func(ctx context.Context) (bool, error) {
			var found bool
			err := database.Runtime.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_events WHERE consumer_name=$1 AND event_id=$2)", messaging.WorkflowGroup, event.EventID).Scan(&found)
			return found, err
		})
	}
	waitLock := func(query string) {
		t.Helper()
		waitFor(query, func(ctx context.Context) (bool, error) {
			var count int
			err := database.Admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=$1 AND wait_event_type='Lock' AND query LIKE $2",
				database.Runtime.Config().ConnConfig.User, "%"+query+"%").Scan(&count)
			return count == 1, err
		})
	}
	wrong := outcome(mismatch, "payment.authorized", 2851, "EUR", mismatch.PaymentAttemptID)
	publish(wrong)
	receipt(wrong)
	wrongCurrency := outcome(mismatch, "payment.authorized", 2850, "USD", mismatch.PaymentAttemptID)
	publish(wrongCurrency)
	receipt(wrongCurrency)
	wrongAttempt := outcome(mismatch, "payment.authorized", 2850, "EUR", uuid.New())
	publish(wrongAttempt)
	receipt(wrongAttempt)
	var diagnostics int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM workflow_diagnostics WHERE order_id=$1 AND reason IN ('PAYMENT_TERMS_MISMATCH','PAYMENT_ATTEMPT_MISMATCH')", mismatch.OrderID.String()).Scan(&diagnostics); err != nil || diagnostics != 3 {
		t.Fatalf("quarantine count %d %v", diagnostics, err)
	}
	cancelAsync := func(id uuid.UUID) <-chan int {
		ch := make(chan int, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "POST", gateway+"/orders/"+id.String()+"/cancel", nil)
			if err != nil {
				ch <- 0
				return
			}
			req.Header.Set("Authorization", "Bearer "+tokens.Valid)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				ch <- 0
				return
			}
			defer resp.Body.Close()
			ch <- resp.StatusCode
		}()
		return ch
	}
	race := func(order domain.CheckoutView, authorizationFirst bool) events.Envelope {
		t.Helper()
		event := outcome(order, "payment.authorized", 2850, "EUR", order.PaymentAttemptID)
		database.WarmRuntime(t, ctx, 3)
		held, err := database.Runtime.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Rollback(ctx)
		if _, err := held.Exec(ctx, "SELECT id FROM orders WHERE id=$1 FOR UPDATE", order.OrderID); err != nil {
			t.Fatal(err)
		}
		var status <-chan int
		expected := 200
		if authorizationFirst {
			publish(event)
			waitLock("LockOrder")
			status = cancelAsync(order.OrderID)
			waitLock("LockOwnedOrder")
			expected = 409
		} else {
			status = cancelAsync(order.OrderID)
			waitLock("LockOwnedOrder")
			publish(event)
			waitLock("LockOrder")
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-status:
			if got != expected {
				t.Fatalf("cancel status %d want %d", got, expected)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancel blocked")
		}
		receipt(event)
		return event
	}
	cancelledEvent := race(cancelWins, false)
	authorizedEvent := race(approvalWins, true)
	publish(cancelledEvent)
	publish(authorizedEvent)
	// A different event ID carrying the same approval must also be harmless.
	duplicate := authorizedEvent
	duplicate.EventID = uuid.NewString()
	publish(duplicate)
	receipt(duplicate)
	failed := outcome(decline, "payment.failed", 2850, "EUR", decline.PaymentAttemptID)
	publish(failed)
	receipt(failed)
	contradiction := outcome(decline, "payment.authorized", 2850, "EUR", decline.PaymentAttemptID)
	publish(contradiction)
	receipt(contradiction)
	opposite := outcome(approvalWins, "payment.failed", 2850, "EUR", approvalWins.PaymentAttemptID)
	publish(opposite)
	receipt(opposite)
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM workflow_diagnostics WHERE reason='CONFLICTING_PAYMENT_DECISION'").Scan(&diagnostics); err != nil || diagnostics != 2 {
		t.Fatalf("contradictory decisions diagnostics %d %v", diagnostics, err)
	}
	clock.Store(now.Add(300 * time.Second).Unix())
	request(t, gateway, "POST", "/orders/"+expiredDraft.OrderID.String()+"/cancel", tokens.Valid, nil, 410, nil)
	request(t, gateway, "POST", "/orders/"+expiredDraft.OrderID.String()+"/cancel", tokens.Valid, nil, 410, nil)
	for _, check := range []struct {
		id                             uuid.UUID
		status                         string
		handoffs, cancels, expirations int
		version                        int64
	}{{cancelWins.OrderID, "CANCELLED", 0, 1, 0, 3}, {approvalWins.OrderID, "RESTAURANT_PENDING", 1, 0, 0, 3}, {decline.OrderID, "PAYMENT_FAILED", 0, 0, 0, 3}, {mismatch.OrderID, "PAYMENT_PENDING", 0, 0, 0, 2}, {expiredDraft.OrderID, "EXPIRED", 0, 0, 1, 2}, {liveDraft.OrderID, "CANCELLED", 0, 1, 0, 2}} {
		var status string
		var handoffs, cancels, expirations int
		var version int64
		if err := database.Runtime.QueryRow(ctx, `SELECT status,version,(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.restaurant-requested'),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.cancelled'),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.draft-expired') FROM orders o WHERE id=$1`, check.id).Scan(&status, &version, &handoffs, &cancels, &expirations); err != nil {
			t.Fatal(err)
		}
		if status != check.status || version != check.version || handoffs != check.handoffs || cancels != check.cancels || expirations != check.expirations {
			t.Fatalf("state %s v%d handoffs %d cancels %d expirations %d", status, version, handoffs, cancels, expirations)
		}
		t.Logf("cancellation actor=%s order=%s status=%s version=%d kitchen_handoffs=%d cancels=%d expiry_facts=%d",
			tokens.Subject, check.id, status, version, handoffs, cancels, expirations)
	}
	var raw []byte
	if err := database.Runtime.QueryRow(ctx, `SELECT event_bytes FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.restaurant-requested'`, approvalWins.OrderID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	handoff, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		RestaurantID uuid.UUID `json:"restaurantId"`
		Items        []struct {
			FoodID   uuid.UUID `json:"foodId"`
			Name     string    `json:"name"`
			Quantity int       `json:"quantity"`
			Note     string    `json:"note"`
		} `json:"items"`
		RestaurantNote string `json:"restaurantNote"`
	}
	if err := json.Unmarshal(handoff.Payload, &payload); err != nil || payload.RestaurantID.String() != "00000000-0000-4000-8000-000000000301" || len(payload.Items) != 1 || payload.Items[0].Quantity != 2 || payload.Items[0].Note != "No onions" || payload.RestaurantNote != "Extra sauce" || handoff.CausationID != authorizedEvent.EventID {
		t.Fatalf("unexpected handoff %+v %v", payload, err)
	}
	// The shared strict event schema rejects extra delivery or customer fields.
	rows, err := database.Runtime.Query(ctx, "SELECT event_id,event_bytes FROM outbox_events")
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string][]byte{}
	for rows.Next() {
		var id uuid.UUID
		var value []byte
		if err := rows.Scan(&id, &value); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		expected[id.String()] = value
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	verifyDraftPublication(t, database.Store, database.Runtime, broker, expected)
	t.Log("cancellation/approval in both lock orders, duplicate approval, decline, three quarantined mismatches, contradictory outcomes, draft expiry and kitchen-only handoff verified")
}
