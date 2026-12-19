package application_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/api"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNotificationInbox(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic, events.DeliveryTopic, events.NotificationTopic)
	var instant atomic.Int64
	instant.Store(time.Now().UTC().Truncate(time.Microsecond).UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	inbox := application.NewNotifications(database.Store, clock)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	consumer, err := messaging.NewConsumer(brokers, "notification-acceptance", []string{events.OrderTopic, events.RestaurantTopic, events.DeliveryTopic, events.NotificationTopic}, inbox.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	customer, owner, driver, order, ticket, offer, restaurant := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	makeEvent := func(kind, producer string, aggregate uuid.UUID, version int64, payload any) events.Envelope {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		now, _ := clock(ctx, nil)
		return events.Envelope{EventID: uuid.NewString(), EventType: kind, EventVersion: 1, OccurredAt: now, Producer: producer, AggregateID: aggregate.String(), AggregateVersion: version, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: "fixture-correlation", CausationID: "fixture-source", Payload: raw}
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
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(event.OrderID), Value: encode(event)}).FirstErr(); err != nil {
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
	progress := func(version int64) events.Envelope {
		return makeEvent("order.progress-updated", "order-service", order, version, map[string]any{"customerId": customer, "orderVersion": version, "orderStatus": "CONFIRMED", "kitchenStatus": "READY", "deliveryStatus": "WAITING_FOR_DRIVER"})
	}
	first := progress(4)
	ownerEvent := makeEvent("restaurant.ticket-created", "restaurant-service", ticket, 1, map[string]any{"ticketId": ticket, "restaurantId": restaurant, "ownerUserId": owner, "responseDeadline": time.UnixMicro(instant.Load()).UTC().Add(2 * time.Minute)})
	driverEvent := makeEvent("delivery.offer-created", "delivery-service", offer, 1, map[string]any{"offerId": offer, "driverId": driver, "pickupZone": "A", "destinationZone": "B", "expiresAt": time.UnixMicro(instant.Load()).UTC().Add(30 * time.Second)})
	for _, item := range []struct {
		topic string
		event events.Envelope
	}{{events.OrderTopic, first}, {events.RestaurantTopic, ownerEvent}, {events.DeliveryTopic, driverEvent}} {
		send(item.topic, item.event)
		send(item.topic, item.event)
	}
	count := func(want int) {
		t.Helper()
		var notifications, jobs, outbox int
		if err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM notifications),(SELECT count(*) FROM notification_deliveries),(SELECT count(*) FROM outbox_events)").Scan(&notifications, &jobs, &outbox); err != nil || notifications != want || jobs != want || outbox != want {
			t.Fatalf("notification effects %d %d %d want %d: %v", notifications, jobs, outbox, want, err)
		}
	}
	count(3)
	// Independent workers compete for the same recipient cursor, holding two
	// separate transactions with the recipient row locked by a third connection.
	hold, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM recipient_cursors WHERE recipient_id=$1 FOR UPDATE", customer); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, event := range []events.Envelope{progress(5), progress(6)} {
		raw := encode(event)
		go func() {
			ready <- struct{}{}
			<-start
			results <- inbox.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Partition: 3, Offset: int64(100 + i), Key: []byte(order.String()), Value: raw})
		}()
	}
	<-ready
	<-ready
	close(start)
	waitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	locked := 0
	for locked < 2 && waitCtx.Err() == nil {
		if err := database.Runtime.QueryRow(waitCtx, `SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND (query LIKE '%AllocateCursor%' OR query LIKE '%EnsureRecipient%')`).Scan(&locked); err != nil {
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
	stop()
	releaseErr := hold.Rollback(ctx)
	if locked != 2 || releaseErr != nil {
		t.Fatalf("cursor contention %d %v", locked, releaseErr)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	count(5)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(inbox, verifier, database.Store.Ready)
	server := httptest.NewServer(router)
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	issue := func(recipient uuid.UUID, role string) string {
		t.Helper()
		token, err := tokens.Issue(recipient.String(), role)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	tokenCustomer, tokenOwner, tokenDriver := issue(customer, auth.Customer), issue(owner, auth.RestaurantOwner), issue(driver, auth.Driver)
	call := func(method, path, token string, want int) json.RawMessage {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, method, gateway+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("X-User-ID", customer.String())
		res, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != want {
			t.Fatalf("%s %s got %d want %d: %s", method, path, res.StatusCode, want, raw)
		}
		return raw
	}
	var own, ownerList, driverList []domain.NotificationView
	if err := json.Unmarshal(call("GET", "/notifications", tokenCustomer, 200), &own); err != nil || len(own) != 3 {
		t.Fatalf("customer inbox %v %v", own, err)
	}
	for i, item := range own {
		if item.Cursor != int64(i+1) || item.Channel != "IN_APP" || item.OrderID != order {
			t.Fatalf("cursor/recipient entry %+v", item)
		}
	}
	if err := json.Unmarshal(call("GET", "/notifications", tokenOwner, 200), &ownerList); err != nil || len(ownerList) != 1 || ownerList[0].SourceEventID != ownerEvent.EventID {
		t.Fatalf("owner inbox %v %v", ownerList, err)
	}
	if err := json.Unmarshal(call("GET", "/notifications", tokenDriver, 200), &driverList); err != nil || len(driverList) != 1 || driverList[0].SourceEventID != driverEvent.EventID {
		t.Fatalf("driver inbox %v %v", driverList, err)
	}
	var page []domain.NotificationView
	if err := json.Unmarshal(call("GET", "/notifications?after=1&limit=1", tokenCustomer, 200), &page); err != nil || len(page) != 1 || page[0].Cursor != 2 {
		t.Fatalf("cursor page %v %v", page, err)
	}
	path := "/notifications/" + own[0].ID.String() + "/read"
	call("POST", path, tokenDriver, 404)
	var firstRead, repeatRead domain.NotificationView
	if err := json.Unmarshal(call("POST", path, tokenCustomer, 200), &firstRead); err != nil || firstRead.ReadAt == nil {
		t.Fatalf("mark read %v %v", firstRead, err)
	}
	instant.Add(time.Minute.Microseconds())
	if err := json.Unmarshal(call("POST", path, tokenCustomer, 200), &repeatRead); err != nil || repeatRead.ReadAt == nil || !repeatRead.ReadAt.Equal(*firstRead.ReadAt) {
		t.Fatalf("read replay %v %v", repeatRead, err)
	}
	count(5)
	// The actual outbox publisher emits created events. Feed them into the
	// same consumer on the notification topic to prove zero feedback effects.
	publisherClient, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer publisherClient.Close()
	publisherCtx, stopPublisher := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- messaging.NewPublisher(database.Store, publisherClient).Run(publisherCtx) }()
	defer func() {
		stopPublisher()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	consumed := 0
	for consumed < 5 {
		n, err := consumer.PollOnce(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		consumed += n
	}
	feedback := makeEvent("notification.delivery-succeeded", "notification-service", own[0].ID, 2, map[string]any{"notificationId": own[0].ID, "channel": "IN_APP", "resultCode": "SUCCEEDED"})
	send(events.NotificationTopic, feedback)
	count(5)
	var diagnostics int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM notification_diagnostics").Scan(&diagnostics); err != nil || diagnostics != 0 {
		t.Fatalf("unexpected diagnostics %d %v", diagnostics, err)
	}
	t.Log("three recipient scopes, exact replay, two contending cursor allocations, first-read timestamp, denied cross-recipient mark and zero feedback notifications")
}
