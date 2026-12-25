package application_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestSagaRecovery(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Now().UTC().Truncate(time.Microsecond)
	var instant atomic.Int64
	instant.Store(now.UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	drafts := application.NewDrafts(database.Store, clock)
	inbox, err := application.NewInbox(database.Store, "workflow", application.NewWorkflow(drafts).Handle, application.DefaultReplayPolicy(), clock)
	if err != nil {
		t.Fatal(err)
	}
	order, ticket, restaurant := uuid.New(), uuid.New(), uuid.New()
	correlation := uuid.NewString()
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO orders(id,customer_id,restaurant_id,status,version,created_at,expires_at,correlation_id,ticket_id,kitchen_status,delivery_status,kitchen_cancellation_pending)
		VALUES($1,$2,$3,'DELIVERY_FAILED',5,$4,$5,$6,$7,'ACCEPTED','FAILED',true)`, order, uuid.New(), restaurant, now, now.Add(5*time.Minute), correlation, ticket); err != nil {
		t.Fatal(err)
	}
	err = database.Store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOrder(ctx, order)
		if err != nil {
			return err
		}
		return application.AppendOutbox(ctx, q, repository.State(row), now, uuid.NewString(), 0, domain.KitchenCancellationRequested,
			map[string]any{"ticketId": ticket, "restaurantId": restaurant, "reason": "NO_DRIVER"})
	})
	if err != nil {
		t.Fatal(err)
	}
	var request uuid.UUID
	var original []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT event_id,event_bytes FROM outbox_events WHERE aggregate_id=$1", order).Scan(&request, &original); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]any{"ticketId": ticket, "restaurantId": restaurant, "ticketVersion": 3, "reason": "NO_DRIVER"})
	if err != nil {
		t.Fatal(err)
	}
	ack := events.Envelope{EventID: uuid.NewString(), EventType: "restaurant.ticket-cancelled", EventVersion: 1, OccurredAt: now, Producer: "restaurant-service", AggregateID: ticket.String(), AggregateVersion: 3, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: correlation, CausationID: request.String(), Payload: payload}
	raw, err := json.Marshal(ack)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	reached, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-restaurant" || r.URL.Path != "/internal/restaurants/orders/"+order.String()+"/recovery/"+request.String() {
			t.Error("wrong recovery identity")
		}
		call := calls.Add(1)
		if call == 1 {
			close(reached)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		if call > 2 && call < 7 {
			w.WriteHeader(503)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"orderId": order, "requestId": request, "state": "ABSENT", "outcomes": []any{}}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client, err := application.NewQuoteClient(server.URL, "fixture-restaurant", server.URL, "fixture-delivery")
	if err != nil {
		t.Fatal(err)
	}
	worker := application.NewSagaWorker(drafts, inbox, client)
	check := func(want bool) {
		t.Helper()
		worked, err := worker.RunOnce(ctx)
		if err != nil || worked != want {
			t.Fatalf("saga run %t want %t: %v", worked, want, err)
		}
	}
	instant.Add((30 * time.Second).Microseconds())
	check(false)
	if calls.Load() != 0 {
		t.Fatal("looked up an unpublished request")
	}
	if _, err := database.Runtime.Exec(ctx, "UPDATE outbox_events SET published_at=$2 WHERE event_id=$1", request, now); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() {
		_, err := worker.RunOnce(ctx)
		finished <- err
	}()
	select {
	case <-reached:
	case err := <-finished:
		t.Fatalf("worker stopped before lookup: %v", err)
	}
	check(false)
	instant.Add((11 * time.Second).Microseconds())
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	check(true)
	var republished bool
	if err := database.Runtime.QueryRow(ctx, "SELECT published_at IS NULL AND event_bytes=$2 FROM outbox_events WHERE event_id=$1", request, original).Scan(&republished); err != nil || !republished {
		t.Fatalf("original request was not requeued: %v", err)
	}
	if _, err := database.Runtime.Exec(ctx, "UPDATE outbox_events SET published_at=$2 WHERE event_id=$1", request, now); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		instant.Add((30 * time.Second).Microseconds())
		check(true)
		worker = application.NewSagaWorker(drafts, inbox, client)
	}
	check(false)
	if calls.Load() != 6 {
		t.Fatalf("unexpected lookup count %d", calls.Load())
	}
	var ok bool
	if err := database.Runtime.QueryRow(ctx, `SELECT state='ESCALATED' AND attempts=5 AND lease_token IS NULL
		AND (SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_id=$2 AND event_bytes=$3)=1
		FROM order_saga WHERE order_id=$1`, order, request, original).Scan(&ok); err != nil || !ok {
		t.Fatalf("escalation evidence missing: %v", err)
	}
	record := domain.BrokerRecord{Topic: events.RestaurantTopic, Key: []byte(order.String()), Value: raw}
	if err := inbox.Consume(ctx, record); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Consume(ctx, record); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, `SELECT s.state='RESOLVED' AND resolution_event_id=$2 AND o.status='DELIVERY_FAILED' AND NOT kitchen_cancellation_pending AND o.version=6
		FROM order_saga s JOIN orders o ON o.id=s.order_id WHERE o.id=$1`, order, ack.EventID).Scan(&ok); err != nil || !ok {
		t.Fatalf("late acknowledgement evidence missing: %v", err)
	}
}
