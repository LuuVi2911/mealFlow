package application_test

import (
	"context"
	"encoding/json"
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
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOrderLifecycleReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic, events.PaymentTopic, events.DeliveryTopic)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var instant atomic.Int64
	instant.Store(now.UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	drafts := application.NewDrafts(database.Store, clock)
	fixtureServer := func(name string) *httptest.Server {
		t.Helper()
		raw, err := os.ReadFile("../api/testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(raw); err != nil {
				t.Error(err)
			}
		}))
	}
	menu, route := fixtureServer("quote-menu-v1.json"), fixtureServer("quote-route-v1.json")
	defer menu.Close()
	defer route.Close()
	quoteClient, err := application.NewQuoteClient(menu.URL, "fixture-restaurant", route.URL, "fixture-delivery")
	if err != nil {
		t.Fatal(err)
	}
	quotes := application.NewQuotes(drafts, quoteClient)
	workflow := application.NewWorkflow(drafts)
	group := "o05-test"
	inbox, err := application.NewInbox(database.Store, group, workflow.Handle, application.ReplayPolicy{MaxAttempts: 8, BaseDelay: time.Millisecond, MaxDelay: time.Second}, clock)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	consumer, err := messaging.NewConsumer(brokers, group, []string{events.RestaurantTopic, events.PaymentTopic, events.DeliveryTopic}, inbox.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	dataBytes, err := os.ReadFile("../api/testdata/create-draft-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var data domain.DraftData
	if err := json.Unmarshal(dataBytes, &data); err != nil {
		t.Fatal(err)
	}
	type fixture struct {
		order, ticket, delivery, assignment, driver, restaurant uuid.UUID
		correlation, request, offer                             string
		pickupZone, destZone                                    string
	}
	envelope := func(f fixture, eventType, producerName string, aggregate uuid.UUID, version int64, cause string, payload any) events.Envelope {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return events.Envelope{EventID: uuid.NewString(), EventType: eventType, EventVersion: 1, OccurredAt: time.UnixMicro(instant.Load()).UTC(), Producer: producerName, AggregateID: aggregate.String(), AggregateVersion: version, OrderID: f.order.String(), PartitionKey: f.order.String(), CorrelationID: f.correlation, CausationID: cause, Payload: raw}
	}
	encode := func(event events.Envelope) []byte {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	send := func(topic string, event events.Envelope) {
		t.Helper()
		raw := encode(event)
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(event.OrderID), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		for {
			n, err := consumer.PollOnce(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			if n == 1 {
				break
			}
		}
	}
	findEvent := func(order uuid.UUID, kind string) string {
		t.Helper()
		var id string
		if err := database.Runtime.QueryRow(ctx, `SELECT event_id::text FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'=$2`, order, kind).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	makeOrder := func() fixture {
		t.Helper()
		actor := application.RequestIdentity{CustomerID: uuid.New(), RequestID: uuid.NewString(), CorrelationID: uuid.NewString()}
		draft, err := drafts.Create(ctx, actor, data)
		if err != nil {
			t.Fatal(err)
		}
		quote, err := quotes.Quote(ctx, actor, draft.OrderID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := quotes.Checkout(ctx, actor, draft.OrderID, uuid.NewString(), domain.CheckoutRequest{QuoteID: quote.QuoteID, ExpectedVersion: quote.DraftVersion}); err != nil {
			t.Fatal(err)
		}
		f := fixture{order: draft.OrderID, ticket: uuid.New(), delivery: uuid.New(), assignment: uuid.New(), driver: uuid.New(), correlation: actor.CorrelationID}
		var attempt uuid.UUID
		var total int64
		var currency string
		if err := database.Runtime.QueryRow(ctx, `SELECT o.payment_attempt_id,s.total_minor,s.currency,s.restaurant_id,s.pickup_zone,s.destination_zone FROM orders o JOIN order_snapshots s ON s.order_id=o.id WHERE o.id=$1`, f.order).Scan(&attempt, &total, &currency, &f.restaurant, &f.pickupZone, &f.destZone); err != nil {
			t.Fatal(err)
		}
		payment := uuid.New()
		pay := envelope(f, "payment.authorized", "payment-service", payment, 1, findEvent(f.order, "order.payment-requested"), map[string]any{"paymentId": payment, "attemptId": attempt, "amountMinor": total, "currency": currency, "resultCode": "APPROVED"})
		send(events.PaymentTopic, pay)
		accepted := envelope(f, "restaurant.order-accepted", "restaurant-service", f.ticket, 2, "fixture-owner-command", map[string]any{"ticketId": f.ticket, "restaurantId": f.restaurant, "ticketVersion": 2})
		send(events.RestaurantTopic, accepted)
		f.request = findEvent(f.order, "order.delivery-requested")
		return f
	}
	kitchen := func(f fixture, kind string, version int64) events.Envelope {
		return envelope(f, kind, "restaurant-service", f.ticket, version, "fixture-owner-command", map[string]any{"ticketId": f.ticket, "restaurantId": f.restaurant, "ticketVersion": version})
	}
	offer := func(f *fixture) events.Envelope {
		id := uuid.New()
		event := envelope(*f, "delivery.offer-created", "delivery-service", id, 1, f.request, map[string]any{"offerId": id, "driverId": f.driver, "pickupZone": f.pickupZone, "destinationZone": f.destZone, "expiresAt": time.UnixMicro(instant.Load()).UTC().Add(30 * time.Second)})
		f.offer = event.EventID
		return event
	}
	assigned := func(f fixture) events.Envelope {
		return envelope(f, "delivery.driver-assigned", "delivery-service", f.delivery, 2, f.offer, map[string]any{"deliveryId": f.delivery, "driverId": f.driver, "assignmentId": f.assignment})
	}
	progress := func(f fixture, kind string, version int64, cause string) events.Envelope {
		return envelope(f, kind, "delivery-service", f.delivery, version, cause, map[string]any{"deliveryId": f.delivery, "driverId": f.driver, "assignmentId": f.assignment, "deliveryVersion": version})
	}
	assertState := func(f fixture, status, kitchen, delivery string, grants int) {
		t.Helper()
		var s, k, d string
		var g int
		if err := database.Runtime.QueryRow(ctx, `SELECT status,kitchen_status,delivery_status,(SELECT count(*) FROM pickup_grants WHERE order_id=o.id) FROM orders o WHERE id=$1`, f.order).Scan(&s, &k, &d, &g); err != nil || s != status || k != kitchen || d != delivery || g != grants {
			t.Fatalf("state %s %s %s %d expected %s %s %s %d: %v", s, k, d, g, status, kitchen, delivery, grants, err)
		}
	}
	replay := func() {
		t.Helper()
		instant.Add(time.Second.Microseconds())
		for {
			changed, err := inbox.ReplayDue(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !changed {
				break
			}
		}
	}
	// Food readiness first. A valid assignment arrives ahead of its offer and
	// must remain pending until Order observes the approved causation link.
	first := makeOrder()
	send(events.RestaurantTopic, kitchen(first, "restaurant.preparation-started", 3))
	send(events.RestaurantTopic, kitchen(first, "restaurant.food-ready", 4))
	assertState(first, "CONFIRMED", "READY", "WAITING_FOR_DRIVER", 0)
	// A synthetic valid pickup can arrive before the assignment and grant.
	futureGrant := application.PickupAuthorizationEventID(first.order, first.assignment).String()
	earlyPickup := progress(first, "delivery.order-picked-up", 3, futureGrant)
	send(events.DeliveryTopic, earlyPickup)
	assertState(first, "CONFIRMED", "READY", "WAITING_FOR_DRIVER", 0)
	firstOffer := offer(&first)
	firstAssigned := assigned(first)
	send(events.DeliveryTopic, firstAssigned)
	var pending int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM pending_events WHERE order_id=$1 AND event_id=$2", first.order, firstAssigned.EventID).Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("assignment pending=%d %v", pending, err)
	}
	send(events.DeliveryTopic, firstOffer)
	replay()
	// Pending rows can be replayed in either order. The first replay may
	// reschedule pickup until the assignment arrives; advance and replay again.
	replay()
	assertState(first, "PICKED_UP", "READY", "PICKED_UP", 1)
	send(events.DeliveryTopic, firstAssigned)
	duplicate := firstAssigned
	duplicate.EventID = uuid.NewString()
	send(events.DeliveryTopic, duplicate)
	assertState(first, "PICKED_UP", "READY", "PICKED_UP", 1)
	grant := findEvent(first.order, "order.pickup-authorized")
	if grant != futureGrant {
		t.Fatal("pickup grant event ID not stable")
	}
	started := progress(first, "delivery.started", 4, grant)
	send(events.DeliveryTopic, started)
	send(events.DeliveryTopic, earlyPickup)
	assertState(first, "DELIVERING", "READY", "DELIVERING", 1)
	complete := progress(first, "delivery.completed", 5, grant)
	send(events.DeliveryTopic, complete)
	send(events.DeliveryTopic, complete)
	complete.EventID = uuid.NewString()
	send(events.DeliveryTopic, complete)
	assertState(first, "DELIVERED", "READY", "DELIVERED", 1)
	findEvent(first.order, "order.delivered")
	// Driver assignment first, then kitchen readiness. A forged correlation or
	// wrong driver cannot bind a delivery or grant permission.
	second := makeOrder()
	send(events.DeliveryTopic, offer(&second))
	bad := assigned(second)
	bad.CorrelationID = "wrong"
	send(events.DeliveryTopic, bad)
	wrongDriver := second
	wrongDriver.driver = uuid.New()
	send(events.DeliveryTopic, assigned(wrongDriver))
	assertState(second, "CONFIRMED", "ACCEPTED", "WAITING_FOR_DRIVER", 0)
	send(events.DeliveryTopic, assigned(second))
	assertState(second, "CONFIRMED", "ACCEPTED", "DRIVER_ASSIGNED", 0)
	send(events.RestaurantTopic, kitchen(second, "restaurant.preparation-started", 3))
	send(events.RestaurantTopic, kitchen(second, "restaurant.food-ready", 4))
	assertState(second, "READY_FOR_PICKUP", "READY", "DRIVER_ASSIGNED", 1)
	// Independent transactions compete for the same order lock.
	third := makeOrder()
	send(events.RestaurantTopic, kitchen(third, "restaurant.preparation-started", 3))
	send(events.DeliveryTopic, offer(&third))
	database.WarmRuntime(t, ctx, 3)
	hold, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hold.Exec(ctx, "SELECT 1 FROM orders WHERE id=$1 FOR UPDATE", third.order); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(ctx)) }()
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, event := range []events.Envelope{kitchen(third, "restaurant.food-ready", 4), assigned(third)} {
		raw := encode(event)
		topic := events.RestaurantTopic
		if i == 1 {
			topic = events.DeliveryTopic
		}
		go func() {
			ready <- struct{}{}
			<-start
			results <- inbox.Consume(ctx, domain.BrokerRecord{Topic: topic, Partition: 2, Offset: int64(100 + i), Key: []byte(event.OrderID), Value: raw})
		}()
	}
	<-ready
	<-ready
	close(start)
	waitCtx, stopWait := context.WithTimeout(ctx, 5*time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	locked := 0
	for locked < 2 && waitCtx.Err() == nil {
		if err := database.Admin.QueryRow(waitCtx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname=current_database() AND usename=$1 AND wait_event_type='Lock' AND query LIKE '%LockOrder%'`,
			database.Runtime.Config().ConnConfig.User).Scan(&locked); err != nil {
			break
		}
		if locked < 2 {
			select {
			case <-ticker.C:
			case <-waitCtx.Done():
			}
		}
	}
	ticker.Stop()
	stopWait()
	releaseErr := hold.Rollback(ctx)
	if releaseErr != nil || locked != 2 {
		t.Fatalf("independent order locks: observed %d, release %v", locked, releaseErr)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	assertState(third, "READY_FOR_PICKUP", "READY", "DRIVER_ASSIGNED", 1)
	var changes int
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id=$1 AND cause IN ('restaurant.food-ready','delivery.driver-assigned')`, third.order).Scan(&changes); err != nil || changes != 2 {
		t.Fatalf("parallel visible facts %d %v", changes, err)
	}
	// Before-pickup NO_DRIVER triggers one kitchen cancellation. Later readiness
	// cannot reopen; acknowledgement advances only the kitchen projection.
	pre := makeOrder()
	instant.Add((5 * time.Minute).Microseconds())
	if alerted, err := workflow.AlertKitchen(ctx, database.Store, 5*time.Minute); err != nil || !alerted {
		t.Fatalf("kitchen stall alert: %t %v", alerted, err)
	}
	if alerted, err := workflow.AlertKitchen(ctx, database.Store, 5*time.Minute); err != nil || alerted {
		t.Fatalf("duplicate kitchen alert: %t %v", alerted, err)
	}
	assertState(pre, "CONFIRMED", "ACCEPTED", "WAITING_FOR_DRIVER", 0)
	failure := envelope(pre, "delivery.failed", "delivery-service", pre.delivery, 2, pre.request, map[string]any{"deliveryId": pre.delivery, "stage": "WAITING_FOR_DRIVER", "reason": "NO_DRIVER", "pickupOccurred": false})
	send(events.DeliveryTopic, failure)
	assertState(pre, "DELIVERY_FAILED", "ACCEPTED", "FAILED", 0)
	cancelEvent := findEvent(pre.order, "order.kitchen-cancellation-requested")
	var outstanding int
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM order_saga WHERE order_id=$1 AND state='WAITING'`, pre.order).Scan(&outstanding); err != nil || outstanding != 1 {
		t.Fatalf("expected only cancellation outstanding: %d %v", outstanding, err)
	}
	send(events.RestaurantTopic, kitchen(pre, "restaurant.food-ready", 4))
	assertState(pre, "DELIVERY_FAILED", "ACCEPTED", "FAILED", 0)
	ack := envelope(pre, "restaurant.ticket-cancelled", "restaurant-service", pre.ticket, 5, cancelEvent, map[string]any{"ticketId": pre.ticket, "restaurantId": pre.restaurant, "ticketVersion": 5, "reason": "NO_DRIVER"})
	send(events.RestaurantTopic, ack)
	assertState(pre, "DELIVERY_FAILED", "CANCELLED", "FAILED", 0)
	var resolved bool
	if err := database.Runtime.QueryRow(ctx, `SELECT state='RESOLVED' AND resolution_event_id=$2 FROM order_saga WHERE order_id=$1 AND request_event_id=$3 AND step='CANCELLATION'`, pre.order, ack.EventID, cancelEvent).Scan(&resolved); err != nil || !resolved {
		t.Fatalf("cancellation acknowledgement missing: %v", err)
	}
	// After pickup, fail only after its missing predecessor arrives. No kitchen
	// cancellation, one review record, never another grant or popularity event.
	post := second
	postGrant := findEvent(post.order, "order.pickup-authorized")
	postFailure := envelope(post, "delivery.failed", "delivery-service", post.delivery, 4, postGrant, map[string]any{"deliveryId": post.delivery, "assignmentId": post.assignment, "stage": "PICKED_UP", "reason": "VEHICLE_FAILURE", "pickupOccurred": true})
	send(events.DeliveryTopic, postFailure)
	assertState(post, "READY_FOR_PICKUP", "READY", "DRIVER_ASSIGNED", 1)
	send(events.DeliveryTopic, progress(post, "delivery.order-picked-up", 3, postGrant))
	replay()
	assertState(post, "DELIVERY_FAILED", "READY", "FAILED", 1)
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM order_saga WHERE order_id=$1 AND state='WAITING'`, post.order).Scan(&outstanding); err != nil || outstanding != 0 {
		t.Fatalf("post-pickup recovery work: %d %v", outstanding, err)
	}
	var reviews, cancels, delivered int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM order_reviews WHERE order_id=$1),(SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.kitchen-cancellation-requested'),(SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.delivered')`, post.order).Scan(&reviews, &cancels, &delivered); err != nil || reviews != 1 || cancels != 0 || delivered != 0 {
		t.Fatalf("post failure %d %d %d %v", reviews, cancels, delivered, err)
	}
	verifyLifecyclePublication(t, ctx, database, brokers, first.order, third.order)
	t.Log("readiness first, assignment first, simultaneous order locks, approved causation deferral, out-of-order pickup/started, terminal cancellation and post-pickup review")
}

func verifyLifecyclePublication(t *testing.T, ctx context.Context, database *testutil.Database, brokers []string, delivered, concurrent uuid.UUID) {
	t.Helper()
	var count int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events").Scan(&count); err != nil {
		t.Fatal(err)
	}
	producer, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	publisherCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- messaging.NewPublisher(database.Store, producer).Run(publisherCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	fetchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	seen := make(map[string]bool)
	var deliveries, grants, progress int
	for len(seen) < count {
		fetch := client.PollFetches(fetchCtx)
		if err := fetch.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetch.Records() {
			event, _, err := events.Decode(record.Value)
			if err != nil {
				t.Fatal(err)
			}
			if seen[event.EventID] || string(record.Key) != event.OrderID {
				t.Fatal("duplicate or wrong key in Order outbox")
			}
			seen[event.EventID] = true
			if event.OrderID == delivered.String() && event.EventType == "order.delivered" {
				deliveries++
				var payload struct {
					Items []struct {
						FoodID   uuid.UUID
						Quantity int32
					}
				}
				if err := json.Unmarshal(event.Payload, &payload); err != nil || len(payload.Items) != 1 || payload.Items[0].Quantity != 2 {
					t.Fatalf("wrong popularity payload %s %v", event.Payload, err)
				}
			}
			if event.OrderID == concurrent.String() && event.EventType == "order.pickup-authorized" {
				grants++
			}
			if event.OrderID == concurrent.String() && event.EventType == "order.progress-updated" {
				progress++
			}
		}
	}
	if deliveries != 1 || grants != 1 || progress < 2 {
		t.Fatalf("delivery=%d grant=%d progress=%d", deliveries, grants, progress)
	}
	t.Logf("Validated %d published Kafka facts including one delivery popularity and one concurrent pickup grant", count)
}
