package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	recovery "github.com/LuuVi2911/mealFlow/contracts/recovery/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/api"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/google/uuid"
)

func TestDeliveryRecoveryLookup(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	routes, err := loadRoutes("")
	if err != nil {
		t.Fatal(err)
	}
	intake := application.NewIntake(database.Store, nil)
	router, err := api.NewRouter(routes, testOrderToken, database.Store.Ready, intake)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/delivery-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(order, request, token string, status int, state recovery.State) [][]byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/internal/delivery/orders/"+order+"/recovery/"+request, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("recovery status %d want %d", res.Code, status)
		}
		if status != http.StatusOK {
			return nil
		}
		var result recovery.Response
		if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil || result.OrderID.String() != order || result.RequestID != request || result.State != state {
			t.Fatalf("invalid recovery response for %s: %v", state, err)
		}
		return result.Outcomes
	}
	lookup(event.OrderID, event.EventID, "invalid", 401, "")
	lookup(event.OrderID, event.EventID, testOrderToken, 200, recovery.Absent)
	consume := func(offset int64, raw []byte) {
		t.Helper()
		if err := intake.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: raw, Offset: offset}); err != nil {
			t.Fatal(err)
		}
	}
	consume(0, raw)
	dispatch := event.EventID
	lookup(uuid.NewString(), event.EventID, testOrderToken, 409, "")
	lookup(event.OrderID, event.EventID, testOrderToken, 200, recovery.Pending)
	driver := uuid.New()
	availability := application.NewAvailability(database.Store, nil)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: driver, ZoneID: "A"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := availability.Set(ctx, driver, domain.Available); err != nil {
		t.Fatal(err)
	}
	if matched, err := application.NewMatcher(database.Store, nil).MatchOne(ctx); err != nil || !matched {
		t.Fatalf("match %v %v", matched, err)
	}
	var offer uuid.UUID
	if err := database.Runtime.QueryRow(ctx, "SELECT id FROM delivery_offers WHERE driver_id=$1", driver).Scan(&offer); err != nil {
		t.Fatal(err)
	}
	if _, err := application.NewConsent(database.Store, nil).Decide(ctx, driver, offer, "accept", ""); err != nil {
		t.Fatal(err)
	}
	outcomes := lookup(event.OrderID, event.EventID, testOrderToken, 200, recovery.Applied)
	if len(outcomes) != 2 {
		t.Fatalf("expected offer and assignment, got %d outcomes", len(outcomes))
	}
	for i, kind := range []string{"offer", "delivery"} {
		var original []byte
		if err := database.Runtime.QueryRow(ctx, "SELECT event_bytes FROM outbox_events WHERE order_id=$1 AND aggregate_kind=$2", event.OrderID, kind).Scan(&original); err != nil || !bytes.Equal(outcomes[i], original) {
			t.Fatalf("incorrect %s outcome: %v", kind, err)
		}
	}
	var grant domain.PickupGrant
	if err := database.Runtime.QueryRow(ctx, "SELECT id,delivery_id FROM assignments WHERE driver_id=$1", driver).Scan(&grant.AssignmentID, &grant.DeliveryID); err != nil {
		t.Fatal(err)
	}
	event.EventID = uuid.NewString()
	event.EventType = "order.pickup-authorized"
	event.AggregateVersion++
	event.Payload, err = json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	consume(1, raw)
	consume(2, raw)
	lookup(event.OrderID, event.EventID, testOrderToken, 200, recovery.Applied)
	lookup(uuid.NewString(), event.EventID, testOrderToken, 409, "")
	event.EventID = uuid.NewString()
	grant.AssignmentID = uuid.New()
	event.Payload, err = json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	consume(3, raw)
	lookup(event.OrderID, event.EventID, testOrderToken, 200, recovery.Quarantined)
	if _, err := database.Runtime.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_kind='offer' AND aggregate_id=$1", offer); err != nil {
		t.Fatal(err)
	}
	lookup(event.OrderID, dispatch, testOrderToken, 409, "")
}
