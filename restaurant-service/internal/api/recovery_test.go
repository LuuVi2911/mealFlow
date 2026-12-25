package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	recovery "github.com/LuuVi2911/mealFlow/contracts/recovery/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/api"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/google/uuid"
)

func TestKitchenRecoveryLookup(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant_recovery")
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	store := repository.New(database.Runtime)
	kitchen := application.NewKitchen(store, nil)
	const token = "fixture-order-token"
	router, err := api.NewRouter(store, nil, token, nil, kitchen)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../application/testdata/kitchen-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(order, request, credential string, want int, state recovery.State) [][]byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/internal/restaurants/orders/"+order+"/recovery/"+request, nil)
		req.Header.Set("Authorization", "Bearer "+credential)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("recovery status %d want %d", res.Code, want)
		}
		if want != http.StatusOK {
			return nil
		}
		var result recovery.Response
		if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil || result.OrderID.String() != order || result.RequestID != request || result.State != state {
			t.Fatalf("invalid recovery response for %s: %v", state, err)
		}
		return result.Outcomes
	}
	lookup(event.OrderID, event.EventID, "invalid", 401, "")
	lookup(event.OrderID, event.EventID, token, 200, "ABSENT")
	consume := func(offset int64, payload []byte) {
		t.Helper()
		err := kitchen.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Partition: 0, Offset: offset, Key: []byte(event.OrderID), Value: payload})
		if err != nil {
			t.Fatal(err)
		}
	}
	consume(0, raw)
	if len(lookup(event.OrderID, event.EventID, token, 200, recovery.Pending)) != 0 {
		t.Fatal("unexpected ticket before catalog recovery")
	}
	if err := repository.SeedCatalog(ctx, database.Runtime); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, "UPDATE kitchen_diagnostics SET next_attempt_at=clock_timestamp() WHERE disposition='PENDING'"); err != nil {
		t.Fatal(err)
	}
	if worked, err := kitchen.ReplayDue(ctx); err != nil || !worked {
		t.Fatalf("recovery worker: %v %v", worked, err)
	}
	kitchen = application.NewKitchen(store, nil)
	lookup(uuid.NewString(), event.EventID, token, 409, "")
	outcomes := lookup(event.OrderID, event.EventID, token, 200, "PENDING")
	var ticket uuid.UUID
	var original []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT aggregate_id,event_bytes FROM outbox_events WHERE aggregate_kind='ticket' AND partition_key=$1", event.OrderID).Scan(&ticket, &original); err != nil {
		t.Fatal(err)
	}
	if len(outcomes) != 1 || !bytes.Equal(outcomes[0], original) {
		t.Fatal("expected original ticket creation bytes")
	}
	cmd := application.Command{
		RestaurantID: uuid.MustParse("00000000-0000-4000-8000-000000000301"),
		OwnerID:      uuid.MustParse("00000000-0000-4000-8000-000000000101"),
		RequestID:    uuid.NewString(),
	}
	if _, err := kitchen.Action(ctx, cmd, uuid.MustParse(event.OrderID), domain.Accept, ""); err != nil {
		t.Fatal(err)
	}
	outcomes = lookup(event.OrderID, event.EventID, token, 200, "APPLIED")
	if len(outcomes) != 2 || !bytes.Equal(outcomes[0], original) {
		t.Fatal("ticket outcomes missing or out of order")
	}
	event.EventType = "order.kitchen-cancellation-requested"
	event.EventID = uuid.NewString()
	event.AggregateVersion++
	event.Payload, err = json.Marshal(map[string]any{"ticketId": ticket, "restaurantId": "00000000-0000-4000-8000-000000000301", "reason": "NO_DRIVER"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	consume(1, raw)
	consume(2, raw)
	outcomes = lookup(event.OrderID, event.EventID, token, 200, "APPLIED")
	if err := database.Runtime.QueryRow(ctx, "SELECT event_bytes FROM outbox_events WHERE aggregate_kind='ticket' AND aggregate_id=$1 AND aggregate_version=3", ticket).Scan(&original); err != nil {
		t.Fatal(err)
	}
	if len(outcomes) != 1 || !bytes.Equal(outcomes[0], original) {
		t.Fatal("expected original cancellation acknowledgement")
	}
	event.EventID = uuid.NewString()
	event.Payload = json.RawMessage(`{"ticketId":"00000000-0000-4000-8000-000000000001","restaurantId":"00000000-0000-4000-8000-000000000301","reason":"NO_DRIVER"}`)
	raw, err = json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	consume(3, raw)
	lookup(event.OrderID, event.EventID, token, 200, "QUARANTINED")
	lookup(uuid.NewString(), event.EventID, token, 409, "")
	if _, err := database.Runtime.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_kind='ticket' AND aggregate_id=$1 AND aggregate_version=1", ticket); err != nil {
		t.Fatal(err)
	}
	lookup(event.OrderID, "00000000-0000-4000-8000-000000001501", token, 409, "")
}
