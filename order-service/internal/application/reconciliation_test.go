package application_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestPaymentReconciliation(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	// Exercise the new migration on a v3 database containing live checkouts.
	conn, err := sql.Open("pgx", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	driver, err := postgres.WithInstance(conn, &postgres.Config{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := iofs.New(os.DirFS("../repository/migrations"), ".")
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.NewWithInstance("iofs", source, "postgres", driver)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(3); err != nil {
		t.Fatal(err)
	}
	if sourceErr, dbErr := migrator.Close(); sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration: %v %v", sourceErr, dbErr)
	}
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.PaymentTopic)
	const orderToken = "synthetic-payment-order-token"
	payment := testutil.StartPayment(t, ctx, brokers, orderToken)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.Unix())
	clockFn := func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil }
	drafts := application.NewDrafts(database.Store, clockFn)
	fixtureServer := func(file, token string) *httptest.Server {
		t.Helper()
		body, err := os.ReadFile("../api/testdata/" + file)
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
	menu := fixtureServer("quote-menu-v1.json", "restaurant-test-token")
	defer menu.Close()
	route := fixtureServer("quote-route-v1.json", "delivery-test-token")
	defer route.Close()
	client, err := application.NewQuoteClient(menu.URL, "restaurant-test-token", route.URL, "delivery-test-token")
	if err != nil {
		t.Fatal(err)
	}
	quotes := application.NewQuotes(drafts, client)
	workflow := application.NewWorkflow(drafts)
	inbox, err := application.NewInbox(database.Store, messaging.WorkflowGroup, workflow.Handle, application.DefaultReplayPolicy(), clockFn)
	if err != nil {
		t.Fatal(err)
	}
	lookup, err := application.NewPaymentLookup(payment.URL, orderToken)
	if err != nil {
		t.Fatal(err)
	}
	policy := application.ReconcilePolicy{InitialWait: time.Second, BaseDelay: time.Second, MaxDelay: 2 * time.Second, LeaseDuration: 5 * time.Second, MaxAttempts: 2}
	reconciler, err := application.NewReconciler(drafts, inbox, lookup, policy)
	if err != nil {
		t.Fatal(err)
	}
	publisherClient, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer publisherClient.Close()
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 2)
	go func() { done <- messaging.NewPublisher(database.Store, publisherClient).Run(workerCtx) }()
	go func() {
		done <- messaging.RunWorkflow(workerCtx, brokers, []string{events.PaymentTopic}, inbox.Consume)
	}()
	defer func() {
		stop()
		for range 2 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}()
	body, err := os.ReadFile("../api/testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var data domain.DraftData
	if err := json.Unmarshal(body, &data); err != nil {
		t.Fatal(err)
	}
	actor := application.RequestIdentity{CustomerID: uuid.New(), RequestID: "fixture-req", CorrelationID: "fixture-corr"}
	checkout := func() domain.CheckoutView {
		t.Helper()
		draft, err := drafts.Create(ctx, actor, data)
		if err != nil {
			t.Fatal(err)
		}
		quote, err := quotes.Quote(ctx, actor, draft.OrderID)
		if err != nil {
			t.Fatal(err)
		}
		result, err := quotes.Checkout(ctx, actor, draft.OrderID, uuid.NewString(), domain.CheckoutRequest{QuoteID: quote.QuoteID, ExpectedVersion: quote.DraftVersion})
		if err != nil {
			t.Fatal(err)
		}
		var view domain.CheckoutView
		if err := json.Unmarshal(result.Body, &view); err != nil {
			t.Fatal(err)
		}
		return view
	}
	waitFor := func(label string, check func(context.Context) (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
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
				t.Fatalf("timeout waiting for %s", label)
			case <-ticker.C:
			}
		}
	}
	state := func(orderID uuid.UUID, want string) {
		t.Helper()
		waitFor(want, func(ctx context.Context) (bool, error) {
			var status string
			err := database.Runtime.QueryRow(ctx, "SELECT status FROM orders WHERE id=$1", orderID).Scan(&status)
			return status == want, err
		})
	}
	waitDecision := func(orderID uuid.UUID) {
		t.Helper()
		waitFor("committed Payment decision, publisher paused", func(ctx context.Context) (bool, error) {
			var exists bool
			err := payment.Runtime.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM payments p JOIN payment_attempts a ON a.payment_id=p.id JOIN outbox_events o ON o.event_id=a.outcome_event_id WHERE p.order_id=$1 AND o.published_at IS NULL)`, orderID).Scan(&exists)
			return exists, err
		})
	}
	processDue := func() {
		t.Helper()
		for range 12 {
			processed, err := reconciler.RunOnce(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !processed {
				return
			}
		}
		t.Fatal("due worker did not drain")
	}
	a, cancelled := checkout(), checkout()
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	state(a.OrderID, "PAYMENT_PENDING")
	state(cancelled.OrderID, "PAYMENT_PENDING")
	waitDecision(a.OrderID)
	waitDecision(cancelled.OrderID)
	// A public/customer token cannot read internal payment decisions.
	req, err := http.NewRequestWithContext(ctx, "GET", payment.URL+"/internal/payments/by-order/"+a.OrderID.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatalf("lookup without token %d", res.StatusCode)
	}
	req, err = http.NewRequestWithContext(ctx, "GET", payment.URL+"/internal/payments/by-order/"+a.OrderID.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer wrong-token")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatal("wrong token exposed decision")
	}
	stored, found, err := lookup.Lookup(ctx, a.OrderID)
	if err != nil || !found {
		t.Fatalf("lookup stored result %t %v", found, err)
	}
	var storedBytes []byte
	if err := payment.Runtime.QueryRow(ctx, `SELECT o.event_bytes FROM payments p JOIN payment_attempts a ON a.payment_id=p.id JOIN outbox_events o ON o.event_id=a.outcome_event_id WHERE p.order_id=$1`, a.OrderID).Scan(&storedBytes); err != nil || !bytes.Equal(stored, storedBytes) {
		t.Fatal("lookup did not preserve original event bytes")
	}
	if _, err := drafts.Cancel(ctx, actor, cancelled.OrderID); err != nil {
		t.Fatal(err)
	}
	clock.Store(now.Add(2 * time.Second).Unix())
	processDue()
	state(a.OrderID, "RESTAURANT_PENDING")
	state(cancelled.OrderID, "CANCELLED")
	// Actual Payment consumer is blocked from inserting payments, while lookup
	// reads can still report 404. Order must reissue exact published request.
	held, err := payment.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Rollback(ctx)
	if _, err := held.Exec(ctx, "LOCK TABLE payments IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	missing := checkout()
	var requestID uuid.UUID
	var requestBytes []byte
	waitFor("original payment request publication", func(ctx context.Context) (bool, error) {
		var published bool
		err := database.Runtime.QueryRow(ctx, `SELECT event_id,event_bytes,published_at IS NOT NULL FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested'`, missing.OrderID).Scan(&requestID, &requestBytes, &published)
		return published, err
	})
	if _, found, err := lookup.Lookup(ctx, missing.OrderID); err != nil || found {
		t.Fatalf("missing decision lookup %t %v", found, err)
	}
	clock.Store(now.Add(4 * time.Second).Unix())
	processDue()
	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	fetchCtx, cancelFetch := context.WithTimeout(ctx, 10*time.Second)
	defer cancelFetch()
	var offsets = map[int64]bool{}
	for len(offsets) < 2 {
		fetches := reader.PollFetches(fetchCtx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			event, _, err := events.Decode(record.Value)
			if err == nil && event.EventID == requestID.String() {
				if !bytes.Equal(record.Value, requestBytes) || string(record.Key) != missing.OrderID.String() {
					t.Error("reissued request bytes/identity changed")
				}
				offsets[record.Offset] = true
			}
		})
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	waitDecision(missing.OrderID)
	clock.Store(now.Add(7 * time.Second).Unix())
	processDue()
	state(missing.OrderID, "RESTAURANT_PENDING")
	// Release publication and let normal Kafka inbox consume the stored decisions.
	payment.ReleasePublisher()
	waitFor("all Payment outcomes acknowledged", func(ctx context.Context) (bool, error) {
		var count int
		err := payment.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count)
		return count == 3, err
	})
	waitFor("late cancelled payment receipt", func(ctx context.Context) (bool, error) {
		var id uuid.UUID
		if err := payment.Runtime.QueryRow(ctx, `SELECT a.outcome_event_id FROM payments p JOIN payment_attempts a ON a.payment_id=p.id WHERE p.order_id=$1`, cancelled.OrderID).Scan(&id); err != nil {
			return false, err
		}
		var receipt bool
		err := database.Runtime.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_events WHERE consumer_name=$1 AND event_id=$2)", messaging.WorkflowGroup, id.String()).Scan(&receipt)
		return receipt, err
	})
	// A real outage cannot become a fabricated decline.
	payment.Stop()
	unreachable := checkout()
	clock.Store(now.Add(9 * time.Second).Unix())
	// A slow prior lookup holds a committed lease. Another worker cannot claim
	// until it expires, and the stale worker cannot finalize the recovered lease.
	entered, release := make(chan struct{}, 1), make(chan struct{}, 1)
	blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		http.Error(w, "unavailable", 503)
	}))
	defer blocked.Close()
	blockedLookup, err := application.NewPaymentLookup(blocked.URL, orderToken)
	if err != nil {
		t.Fatal(err)
	}
	blockedWorker, err := application.NewReconciler(drafts, inbox, blockedLookup, policy)
	if err != nil {
		t.Fatal(err)
	}
	blockedDone := make(chan error, 1)
	go func() {
		processed, err := blockedWorker.RunOnce(ctx)
		if err == nil && !processed {
			err = fmt.Errorf("no lease claimed")
		}
		blockedDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup lease not reached")
	}
	if processed, err := reconciler.RunOnce(ctx); err != nil || processed {
		t.Fatalf("claimed active lease: %v %v", processed, err)
	}
	clock.Store(now.Add(15 * time.Second).Unix())
	processDue()
	release <- struct{}{}
	select {
	case err := <-blockedDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stale worker blocked")
	}
	var firstAttempts int32
	if err := database.Runtime.QueryRow(ctx, "SELECT attempts FROM payment_reconciliations WHERE order_id=$1", unreachable.OrderID).Scan(&firstAttempts); err != nil || firstAttempts != 1 {
		t.Fatalf("expired lease was counted twice: %d %v", firstAttempts, err)
	}
	clock.Store(now.Add(17 * time.Second).Unix())
	processDue()
	state(unreachable.OrderID, "PAYMENT_PENDING")
	var attempts int32
	var escalated bool
	var reason string
	if err := database.Runtime.QueryRow(ctx, "SELECT attempts,escalated_at IS NOT NULL,last_error FROM payment_reconciliations WHERE order_id=$1", unreachable.OrderID).Scan(&attempts, &escalated, &reason); err != nil || attempts != 2 || !escalated || reason != "PAYMENT_UNAVAILABLE" {
		t.Fatalf("escalation %d %v %q %v", attempts, escalated, reason, err)
	}
	clock.Store(now.Add(60 * time.Second).Unix())
	processDue()
	if err := database.Runtime.QueryRow(ctx, "SELECT attempts FROM payment_reconciliations WHERE order_id=$1", unreachable.OrderID).Scan(&attempts); err != nil || attempts != 2 {
		t.Fatal("escalated order was retried")
	}
	for _, check := range []struct {
		id                 uuid.UUID
		status             string
		handoffs, requests int
	}{{a.OrderID, "RESTAURANT_PENDING", 1, 1}, {missing.OrderID, "RESTAURANT_PENDING", 1, 1}, {cancelled.OrderID, "CANCELLED", 0, 1}, {unreachable.OrderID, "PAYMENT_PENDING", 0, 1}} {
		var status string
		var handoffs, requests int
		if err := database.Runtime.QueryRow(ctx, `SELECT status,(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.restaurant-requested'),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested') FROM orders o WHERE id=$1`, check.id).Scan(&status, &handoffs, &requests); err != nil || status != check.status || handoffs != check.handoffs || requests != check.requests {
			t.Fatalf("reconciliation state %s handoffs=%d requests=%d error=%v", status, handoffs, requests, err)
		}
	}
	t.Log("real Payment lookup while publisher paused, unchanged request identity on two Kafka offsets, ignored late authorization, v3 migration preservation, recovered lease, one handoff per eligible order, two bounded unreachable retries and durable escalation")
}
