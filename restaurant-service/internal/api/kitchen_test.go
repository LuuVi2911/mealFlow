package api_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/api"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKitchenTransitionRace(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant_r05")
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := repository.SeedCatalog(ctx, database.Runtime); err != nil {
		t.Fatal(err)
	}
	store := repository.New(database.Runtime)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(now.Unix())
	kitchen := application.NewKitchen(store, func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil })
	raw, err := os.ReadFile("../application/testdata/kitchen-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	fixture, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	newEvent := func() events.Envelope {
		event := fixture
		event.EventID = uuid.NewString()
		event.OrderID = uuid.NewString()
		event.AggregateID = event.OrderID
		event.PartitionKey = event.OrderID
		event.CorrelationID = uuid.NewString()
		return event
	}
	direct := newEvent()
	raw, err = json.Marshal(direct)
	if err != nil {
		t.Fatal(err)
	}
	if err := kitchen.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Partition: 0, Offset: 90000, Key: []byte(direct.OrderID), Value: raw}); err != nil {
		t.Fatal(err)
	}
	// The ticket already exists when the R05 columns migrate from v3 to v4.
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
		t.Fatalf("close migration %v %v", sourceErr, dbErr)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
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
	ownerID := "00000000-0000-4000-8000-000000000101"
	restaurantID := "00000000-0000-4000-8000-000000000301"
	owner, err := tokens.Issue(ownerID, auth.RestaurantOwner)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := tokens.Issue("00000000-0000-4000-8000-000000000102", auth.RestaurantOwner)
	if err != nil {
		t.Fatal(err)
	}
	router, err := api.NewRouter(store, verifier, "fixture-order-token", nil, kitchen)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(router)
	defer server.Close()
	public, err := x509.MarshalPKIXPublicKey(tokens.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}), 0o600); err != nil {
		t.Fatal(err)
	}
	gateway := testutil.StartGateway(t, ctx, testutil.UserFixture{PublicKeyPath: path}, server.URL)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic)
	producer, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 2)
	go func() { done <- messaging.RunKitchen(workerCtx, brokers, []string{events.OrderTopic}, kitchen.Consume) }()
	go func() { done <- messaging.NewPublisher(store, producer).Run(workerCtx) }()
	defer func() {
		stop()
		for range 2 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}()
	publish := func(event events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: raw}).FirstErr(); err != nil {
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
				t.Fatalf("timeout waiting for %s", label)
			case <-ticker.C:
			}
		}
	}
	racing, late, progress, preparing := newEvent(), newEvent(), newEvent(), newEvent()
	crossA, crossB := newEvent(), newEvent()
	for _, event := range []events.Envelope{racing, late, progress, preparing, crossA, crossB} {
		publish(event)
	}
	waitFor("seven tickets", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM restaurant_orders").Scan(&count)
		return count == 7, err
	})
	type result struct {
		status int
		body   []byte
		err    error
	}
	send := func(orderID, action, key, token string) result {
		req, err := http.NewRequestWithContext(ctx, "POST", gateway+"/owner/restaurants/"+restaurantID+"/orders/"+orderID+"/"+action, nil)
		if err != nil {
			return result{err: err}
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return result{err: err}
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		return result{status: resp.StatusCode, body: raw, err: err}
	}
	check := func(got result, want int) {
		t.Helper()
		if got.err != nil || got.status != want {
			t.Fatalf("status %d want %d %s %v", got.status, want, got.body, got.err)
		}
	}
	check(send(progress.OrderID, "ready", "early", owner), 409)
	check(send(progress.OrderID, "accept", "denied", foreign), 404)
	check(send(progress.OrderID, "accept", "customer", tokens.Valid), 403)
	accepted := send(progress.OrderID, "accept", "progress-accept", owner)
	check(accepted, 200)
	check(send(progress.OrderID, "start-preparation", "progress-start", owner), 200)
	ready := send(progress.OrderID, "ready", "", owner)
	check(ready, 200)
	replay := send(progress.OrderID, "accept", "progress-accept", owner)
	check(replay, 200)
	if !bytes.Equal(accepted.body, replay.body) {
		t.Fatal("accepted replay changed after readiness")
	}
	replay = send(progress.OrderID, "ready", "", owner)
	check(replay, 200)
	if !bytes.Equal(ready.body, replay.body) {
		t.Fatal("no-key action replay changed")
	}
	check(send(progress.OrderID, "reject", "progress-accept", owner), 409)
	check(send(preparing.OrderID, "accept", "preparing-accept", owner), 200)
	check(send(preparing.OrderID, "start-preparation", "preparing-start", owner), 200)
	req, err := http.NewRequestWithContext(ctx, "GET", gateway+"/owner/restaurants/"+restaurantID+"/orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+owner)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var queue domain.TicketPage
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&queue) != nil || len(queue.Orders) != 7 {
		t.Fatalf("owner queue %d %+v", resp.StatusCode, queue)
	}
	for _, ticket := range queue.Orders {
		if len(ticket.Items) != 1 || ticket.Items[0].Name != "Veggie Bowl" || ticket.Items[0].Note != "No onions" {
			t.Fatal("owner queue lost snapshot")
		}
	}
	getPage := func(path string) domain.TicketPage {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "GET", gateway+"/owner/restaurants/"+restaurantID+"/orders"+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+owner)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var page domain.TicketPage
		if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&page) != nil {
			t.Fatalf("queue page status %d", resp.StatusCode)
		}
		return page
	}
	firstPage := getPage("?limit=2")
	if len(firstPage.Orders) != 2 || firstPage.NextCursor == "" {
		t.Fatal("queue first page invalid")
	}
	secondPage := getPage("?limit=2&cursor=" + firstPage.NextCursor)
	if len(secondPage.Orders) != 2 || secondPage.NextCursor == "" {
		t.Fatal("queue second page invalid")
	}
	for _, a := range firstPage.Orders {
		for _, b := range secondPage.Orders {
			if a.TicketID == b.TicketID {
				t.Fatal("queue repeated a ticket across pages")
			}
		}
	}
	// The queue is owner-scoped even when the foreign owner has valid credentials.
	foreignQueue, err := http.NewRequestWithContext(ctx, "GET", gateway+"/owner/restaurants/"+restaurantID+"/orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	foreignQueue.Header.Set("Authorization", "Bearer "+foreign)
	foreignResponse, err := http.DefaultClient.Do(foreignQueue)
	if err != nil {
		t.Fatal(err)
	}
	foreignResponse.Body.Close()
	if foreignResponse.StatusCode != 404 {
		t.Fatal("foreign queue was exposed")
	}
	heldCross, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer heldCross.Rollback(ctx)
	for _, event := range []events.Envelope{crossA, crossB} {
		if _, err := heldCross.Exec(ctx, "SELECT id FROM restaurant_orders WHERE order_id=$1 FOR UPDATE", event.OrderID); err != nil {
			t.Fatal(err)
		}
	}
	crossResults := make(chan result, 2)
	for _, event := range []events.Envelope{crossA, crossB} {
		go func() { crossResults <- send(event.OrderID, "accept", "cross-ticket-key", owner) }()
	}
	waitFor("cross-ticket key contenders", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOwnedTicket%'").Scan(&count)
		return count == 2, err
	})
	if err := heldCross.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	crossFirst, crossSecond := <-crossResults, <-crossResults
	if !((crossFirst.status == 200 && crossSecond.status == 409) || (crossSecond.status == 200 && crossFirst.status == 409)) {
		t.Fatalf("cross-ticket status %d %d", crossFirst.status, crossSecond.status)
	}
	var acceptedCross, pendingCross, commandCross, eventCross int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM restaurant_orders WHERE order_id IN ($1,$2) AND status='ACCEPTED' AND version=2),(SELECT count(*) FROM restaurant_orders WHERE order_id IN ($1,$2) AND status='PENDING' AND version=1),(SELECT count(*) FROM kitchen_command_results c JOIN restaurant_orders t ON t.id=c.ticket_id WHERE t.order_id IN ($1,$2)),(SELECT count(*) FROM outbox_events e JOIN restaurant_orders t ON t.id=e.aggregate_id WHERE t.order_id IN ($1,$2) AND convert_from(e.event_bytes,'UTF8')::jsonb->>'eventType'='restaurant.order-accepted')`, crossA.OrderID, crossB.OrderID).Scan(&acceptedCross, &pendingCross, &commandCross, &eventCross); err != nil || acceptedCross != 1 || pendingCross != 1 || commandCross != 1 || eventCross != 1 {
		t.Fatalf("cross-ticket partial effects %d %d %d %d %v", acceptedCross, pendingCross, commandCross, eventCross, err)
	}
	race := func(event events.Envelope, expire bool) []result {
		t.Helper()
		held, err := database.Runtime.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Rollback(ctx)
		if _, err := held.Exec(ctx, "SELECT id FROM restaurant_orders WHERE order_id=$1 FOR UPDATE", event.OrderID); err != nil {
			t.Fatal(err)
		}
		results := make(chan result, 2)
		go func() { results <- send(event.OrderID, "accept", uuid.NewString(), owner) }()
		go func() { results <- send(event.OrderID, "reject", uuid.NewString(), owner) }()
		waitFor("competing ticket locks", func(ctx context.Context) (bool, error) {
			var count int
			err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOwnedTicket%'").Scan(&count)
			return count == 2, err
		})
		if expire {
			clock.Store(now.Add(2 * time.Minute).Unix())
			if _, err := kitchen.SweepExpired(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if expire {
			if _, err := kitchen.SweepExpired(ctx); err != nil {
				t.Fatal(err)
			}
		}
		var output []result
		for range 2 {
			select {
			case got := <-results:
				output = append(output, got)
			case <-time.After(5 * time.Second):
				t.Fatal("ticket action blocked")
			}
		}
		return output
	}
	clock.Store(now.Add(119 * time.Second).Unix())
	competing := race(racing, false)
	if !((competing[0].status == 200 && competing[1].status == 409) || (competing[1].status == 200 && competing[0].status == 409)) {
		t.Fatalf("pending race %d %d", competing[0].status, competing[1].status)
	}
	timed := race(late, true)
	check(timed[0], 409)
	check(timed[1], 409)
	// Response deadline governs pending decisions only. The accepted contender
	// can still begin and finish preparation after it has passed.
	var crossWinner string
	if err := database.Runtime.QueryRow(ctx, "SELECT order_id::text FROM restaurant_orders WHERE order_id IN ($1,$2) AND status='ACCEPTED'", crossA.OrderID, crossB.OrderID).Scan(&crossWinner); err != nil {
		t.Fatal(err)
	}
	check(send(crossWinner, "start-preparation", "after-response-deadline", owner), 200)
	check(send(crossWinner, "ready", "after-response-ready", owner), 200)
	// The worker must expire the existing v3 fixture at equality as well.
	var directStatus, reason string
	if err := database.Runtime.QueryRow(ctx, "SELECT status,reason FROM restaurant_orders WHERE order_id=$1", direct.OrderID).Scan(&directStatus, &reason); err != nil || directStatus != "REJECTED" || reason != "TIMEOUT" {
		t.Fatal("timeout worker missed existing ticket")
	}
	cancelTicket := func(event events.Envelope, previous string, loss bool) {
		t.Helper()
		var id uuid.UUID
		if err := database.Runtime.QueryRow(ctx, "SELECT id FROM restaurant_orders WHERE order_id=$1", event.OrderID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		cancel := event
		cancel.EventID = uuid.NewString()
		cancel.EventType = "order.kitchen-cancellation-requested"
		cancel.AggregateVersion = 5
		cancel.CausationID = "fixture-delivery-failed"
		raw, err := json.Marshal(map[string]any{"ticketId": id, "restaurantId": restaurantID, "reason": "NO_DRIVER"})
		if err != nil {
			t.Fatal(err)
		}
		cancel.Payload = raw
		publish(cancel)
		publish(cancel)
		cancel.EventID = uuid.NewString()
		publish(cancel)
		waitFor("durable cancellation receipt", func(ctx context.Context) (bool, error) {
			var found bool
			err := database.Runtime.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id=$1)", cancel.EventID).Scan(&found)
			return found, err
		})
		var status, prior string
		var prepared bool
		var count int
		if err := database.Runtime.QueryRow(ctx, `SELECT status,previous_status,prepared_loss,(SELECT count(*) FROM outbox_events WHERE aggregate_kind='ticket' AND aggregate_id=t.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='restaurant.ticket-cancelled') FROM restaurant_orders t WHERE order_id=$1`, event.OrderID).Scan(&status, &prior, &prepared, &count); err != nil || status != "CANCELLED" || prior != previous || prepared != loss || count != 1 {
			t.Fatalf("cancel %s %s %v %d %v", status, prior, prepared, count, err)
		}
	}
	cancelTicket(progress, "READY", true)
	cancelTicket(preparing, "PREPARING", false)
	for _, event := range []events.Envelope{racing, late, direct} {
		var decisions int
		var version int64
		if err := database.Runtime.QueryRow(ctx, `SELECT version,(SELECT count(*) FROM outbox_events WHERE aggregate_id=t.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType' IN ('restaurant.order-accepted','restaurant.order-rejected')) FROM restaurant_orders t WHERE order_id=$1`, event.OrderID).Scan(&version, &decisions); err != nil || version != 2 || decisions != 1 {
			t.Fatalf("pending decision effects %d %d %v", version, decisions, err)
		}
	}
	expected := map[string][]byte{}
	rows, err := database.Runtime.Query(ctx, "SELECT event_id,event_bytes FROM outbox_events")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id uuid.UUID
		var value []byte
		if err := rows.Scan(&id, &value); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		envelope, _, err := events.Decode(value)
		if err != nil || envelope.EventType == "order.delivery-requested" {
			rows.Close()
			t.Fatal("invalid kitchen event")
		}
		expected[id.String()] = value
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	waitFor("published kitchen events", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count)
		return count == len(expected), err
	})
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.RestaurantTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	fetchCtx, cancelFetch := context.WithTimeout(ctx, 15*time.Second)
	defer cancelFetch()
	seen := map[string]bool{}
	for len(seen) < len(expected) {
		fetches := consumer.PollFetches(fetchCtx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			event, _, err := events.Decode(record.Value)
			if err != nil || !bytes.Equal(record.Value, expected[event.EventID]) || string(record.Key) != event.OrderID {
				t.Error("kitchen Kafka envelope mismatch")
				return
			}
			seen[event.EventID] = true
		})
	}
	t.Log("owner queue pagination and denial, accept/reject/timeout races, cross-ticket key rollback, exact equality, preparation after response deadline, saved replays, cancellation prior state/loss and exact Kafka bytes")
}
