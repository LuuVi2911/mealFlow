package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDraftExpiry(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.Unix())
	drafts := application.NewDrafts(database.Store, func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil })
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
	client, err := application.NewQuoteClient("http://127.0.0.1:1", "fixture-restaurant", "http://127.0.0.1:1", "fixture-delivery")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.NewRouter(drafts, verifier, database.Store.Ready, application.NewQuotes(drafts, client)))
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	createBody, err := os.ReadFile("testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	editBody, err := os.ReadFile("testdata/edit-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	type draftResponse struct {
		OrderID   string    `json:"orderId"`
		Status    string    `json:"status"`
		Version   int64     `json:"version"`
		ExpiresAt time.Time `json:"expiresAt"`
		Items     []struct {
			FoodID   string `json:"foodId"`
			Quantity int    `json:"quantity"`
		} `json:"items"`
	}
	create := func(body []byte) draftResponse {
		t.Helper()
		var result draftResponse
		request(t, gateway, "POST", "/orders", tokens.Valid, body, 201, &result)
		if result.OrderID == "" || result.Status != "DRAFT" || result.Version != 1 || !result.ExpiresAt.Equal(now.Add(5*time.Minute)) {
			t.Fatalf("new draft: %+v", result)
		}
		return result
	}
	first := create(createBody)
	second := create([]byte(`{}`))
	third := create(createBody)
	workerDraft := create([]byte(`{}`))
	waitingDraft := create(createBody)
	// Owner list pagination and detail round-trip through the normal public route.
	var ownedPage struct {
		Orders     []draftResponse `json:"orders"`
		NextCursor string          `json:"nextCursor"`
	}
	request(t, gateway, "GET", "/orders?limit=2", tokens.Valid, nil, 200, &ownedPage)
	if len(ownedPage.Orders) != 2 || ownedPage.NextCursor == "" {
		t.Fatal("first owner page incomplete")
	}
	var nextPage struct {
		Orders     []draftResponse `json:"orders"`
		NextCursor string          `json:"nextCursor"`
	}
	request(t, gateway, "GET", "/orders?limit=2&cursor="+url.QueryEscape(ownedPage.NextCursor), tokens.Valid, nil, 200, &nextPage)
	seen := map[string]bool{}
	for _, item := range append(ownedPage.Orders, nextPage.Orders...) {
		if seen[item.OrderID] {
			t.Fatal("duplicate order across pages")
		}
		seen[item.OrderID] = true
	}
	if len(seen) != 4 || nextPage.NextCursor == "" {
		t.Fatal("second owner page incomplete")
	}
	var detail draftResponse
	request(t, gateway, "GET", "/orders/"+first.OrderID, tokens.Valid, nil, 200, &detail)
	if detail.OrderID != first.OrderID || len(detail.Items) != 1 || detail.Items[0].Quantity != 2 {
		t.Fatalf("draft detail: %+v", detail)
	}
	// Prepare a real existing quote record (O07 will create these for customers).
	quoteID := uuid.New()
	_, err = database.Runtime.Exec(ctx, `INSERT INTO order_quotes(id,order_id,customer_id,restaurant_id,draft_version,menu_version,route_version,menu_terms,route_terms,pickup_id,destination_id,pickup_zone,destination_zone,estimated_minutes,subtotal_minor,delivery_fee_minor,total_minor,currency,created_at,valid_until,terms_fingerprint)
	VALUES($1,$2,$3,'00000000-0000-4000-8000-000000000301',1,1,1,'{}','{}','REST_01','HOME_02','A','B',15,2400,450,2850,'EUR',$4,$5,$6)`, quoteID, first.OrderID, tokens.Subject, now, first.ExpiresAt, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, "UPDATE orders SET current_quote_id=$1 WHERE id=$2", quoteID, first.OrderID); err != nil {
		t.Fatal(err)
	}
	// Foreign owner cannot read, edit or advance the expired state of another customer.
	request(t, gateway, "PATCH", "/orders/"+first.OrderID, other, editBody, 404, nil)
	request(t, gateway, "GET", "/orders/"+first.OrderID, other, nil, 404, nil)
	request(t, gateway, "GET", "/orders/"+first.OrderID+"/history", other, nil, 404, nil)
	var otherList struct {
		Orders []json.RawMessage `json:"orders"`
	}
	request(t, gateway, "GET", "/orders", other, nil, 200, &otherList)
	if len(otherList.Orders) != 0 || otherList.Orders == nil {
		t.Fatal("other customer list leaked drafts or returned null")
	}
	clock.Store(now.Add(299 * time.Second).Unix())
	var edited draftResponse
	request(t, gateway, "PATCH", "/orders/"+first.OrderID, tokens.Valid, editBody, 200, &edited)
	if edited.Version != 2 || !edited.ExpiresAt.Equal(first.ExpiresAt) || len(edited.Items) != 1 || edited.Items[0].Quantity != 1 {
		t.Fatalf("edited draft: %+v", edited)
	}
	request(t, gateway, "PATCH", "/orders/"+first.OrderID, tokens.Valid, editBody, 409, nil)
	var invalidated, retained bool
	if err := database.Runtime.QueryRow(ctx, "SELECT current_quote_id IS NULL, EXISTS(SELECT 1 FROM order_quotes WHERE id=$1) FROM orders WHERE id=$2", quoteID, first.OrderID).Scan(&invalidated, &retained); err != nil || !invalidated || !retained {
		t.Fatalf("quote invalidation: %t %t %v", invalidated, retained, err)
	}
	// Cross the exact deadline while an authorized edit is waiting on the row lock.
	held, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Rollback(ctx)
	if _, err := held.Exec(ctx, "SELECT id FROM orders WHERE id=$1 FOR UPDATE", waitingDraft.OrderID); err != nil {
		t.Fatal(err)
	}
	status := make(chan int, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, "PATCH", gateway+"/orders/"+waitingDraft.OrderID, bytes.NewReader(editBody))
		if err != nil {
			status <- 0
			return
		}
		req.Header.Set("Authorization", "Bearer "+tokens.Valid)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			status <- 0
			return
		}
		resp.Body.Close()
		status <- resp.StatusCode
	}()
	barrierCtx, cancelBarrier := context.WithTimeout(ctx, 2*time.Second)
	defer cancelBarrier()
	barrier := time.NewTicker(5 * time.Millisecond)
	defer barrier.Stop()
	for {
		var waiting int
		if err := database.Runtime.QueryRow(barrierCtx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOwnedOrder%'").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting == 1 {
			break
		}
		select {
		case <-barrierCtx.Done():
			t.Fatal("edit did not wait for row lock")
		case <-barrier.C:
		}
	}
	clock.Store(now.Add(300 * time.Second).Unix())
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := <-status; got != 410 {
		t.Fatalf("edit crossing expiry returned %d", got)
	}
	t.Log("edit waiting on a database row lock crossed exact expiry and returned 410")
	request(t, gateway, "PATCH", "/orders/"+second.OrderID, other, editBody, 404, nil)
	var previous string
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM orders WHERE id=$1", second.OrderID).Scan(&previous); err != nil || previous != "DRAFT" {
		t.Fatalf("foreign expired edit changed order: %s %v", previous, err)
	}
	request(t, gateway, "PATCH", "/orders/"+second.OrderID, tokens.Valid, editBody, 410, nil)
	clock.Store(now.Add(301 * time.Second).Unix())
	request(t, gateway, "PATCH", "/orders/"+third.OrderID, tokens.Valid, editBody, 410, nil)
	request(t, gateway, "PATCH", "/orders/"+third.OrderID, tokens.Valid, editBody, 410, nil)
	request(t, gateway, "PATCH", "/orders/"+first.OrderID, tokens.Valid, []byte(`{"expectedVersion":2,"restaurantNote":"late"}`), 410, nil)
	// Restart the worker after the handlers independently enforced expiry.
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- drafts.RunExpiry(workerCtx, 10*time.Millisecond) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var status string
		err := database.Runtime.QueryRow(waitCtx, "SELECT status FROM orders WHERE id=$1", workerDraft.OrderID).Scan(&status)
		if err != nil {
			t.Fatal(err)
		}
		if status == "EXPIRED" {
			break
		}
		select {
		case <-waitCtx.Done():
			t.Fatal("restarted worker did not expire due draft")
		case <-ticker.C:
		}
	}
	for _, draft := range []draftResponse{first, second, third, workerDraft, waitingDraft} {
		var status string
		var expiry time.Time
		var grants, payments, expiryFacts int
		var version int64
		err := database.Runtime.QueryRow(ctx, `SELECT status,expires_at,version,(SELECT count(*) FROM pickup_grants WHERE order_id=o.id),
            (SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'),
            (SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.draft-expired') FROM orders o WHERE id=$1`, draft.OrderID).Scan(&status, &expiry, &version, &grants, &payments, &expiryFacts)
		if err != nil {
			t.Fatal(err)
		}
		wantVersion := int64(2)
		if draft.OrderID == first.OrderID {
			wantVersion = 3
		}
		if status != "EXPIRED" || version != wantVersion || !expiry.Equal(draft.ExpiresAt) || grants != 0 || payments != 0 || expiryFacts != 1 {
			t.Fatalf("bad expiry for %s: %s %d %v %d %d %d", draft.OrderID, status, version, expiry, grants, payments, expiryFacts)
		}
		var history struct {
			History []json.RawMessage `json:"history"`
		}
		request(t, gateway, "GET", "/orders/"+draft.OrderID+"/history", tokens.Valid, nil, 200, &history)
		if len(history.History) != int(version) {
			t.Fatalf("history count %d want %d", len(history.History), version)
		}
		t.Logf("expiry actor=%s order=%s status=%s version=%d grants=%d payments=%d expiry_facts=%d",
			tokens.Subject, draft.OrderID, status, version, grants, payments, expiryFacts)
	}
	rows, err := database.Runtime.Query(ctx, "SELECT event_bytes FROM outbox_events")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	expected := map[string][]byte{}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		event, _, err := events.Decode(raw)
		if err != nil {
			t.Fatalf("invalid draft event: %v", err)
		}
		expected[event.EventID] = raw
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(expected) != 16 {
		t.Fatalf("outbox count %d want 16", len(expected))
	}
	verifyDraftPublication(t, database.Store, database.Runtime, testutil.KafkaBrokers(t, ctx), expected)
	t.Log("five exact draft expirations, one per draft, no payment or pickup grant; edit at +299s preserved original deadline and invalidated quote")
}

func request(t *testing.T, base, method, path, token string, body []byte, want int, result any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("%s %s: got %d want %d", method, path, resp.StatusCode, want)
	}
	if result != nil {
		if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
			t.Fatal(err)
		}
	} else if want == http.StatusGone {
		var envelope struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil || envelope.Error.Code != "DRAFT_EXPIRED" {
			t.Fatalf("expiry error code: %q %v", envelope.Error.Code, err)
		}
	}
}

func verifyDraftPublication(t *testing.T, store *repository.Store, pool *pgxpool.Pool, brokers []string, expected map[string][]byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	producer, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- messaging.NewPublisher(store, producer).Run(workerCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	seen := map[string]bool{}
	for len(seen) < len(expected) {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			event, _, err := events.Decode(record.Value)
			if err != nil {
				return
			}
			raw, ok := expected[event.EventID]
			if !ok {
				return
			}
			if !bytes.Equal(raw, record.Value) || string(record.Key) != event.OrderID {
				t.Error("published bytes or order partition key changed")
			}
			if !seen[event.EventID] {
				t.Logf("broker event=%s kind=%s order=%s version=%d topic=%s partition=%d offset=%d",
					event.EventID, event.EventType, event.OrderID, event.AggregateVersion, record.Topic, record.Partition, record.Offset)
			}
			seen[event.EventID] = true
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
			t.Fatal("missing published markers")
		case <-ticker.C:
		}
	}
	t.Logf("Kafka acknowledged %d exact draft facts", len(seen))
}
