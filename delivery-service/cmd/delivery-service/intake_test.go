package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDeliveryIntake(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic, events.DeliveryTopic)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := x509.MarshalPKIXPublicKey(tokens.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	publicPath := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(publicPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicKey}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DELIVERY_MIGRATION_DATABASE_URL", database.MigrationURL)
	t.Setenv("DELIVERY_DATABASE_URL", database.RuntimeURL)
	t.Setenv("DELIVERY_ORDER_SERVICE_TOKEN", testOrderToken)
	t.Setenv("ORDER_DELIVERY_SERVICE_TOKEN", "fixture-order-details")
	t.Setenv("DELIVERY_ORDER_URL", "http://127.0.0.1:1")
	t.Setenv("DELIVERY_STALL_TARGET", "5m")
	t.Setenv("DELIVERY_JWT_PUBLIC_KEY_FILE", publicPath)
	t.Setenv("DELIVERY_KAFKA_BROKERS", brokers[0])
	t.Setenv("DELIVERY_DRIVER_FIXTURE_FILE", "testdata/driver-fixture-v1.json")
	t.Setenv("DELIVERY_ROUTE_FIXTURE_FILE", "")
	if err := run(ctx, []string{"migrate"}); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"seed-drivers"}); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"seed-drivers"}); err != nil {
		t.Fatal(err)
	}
	address := testutil.FreeAddress(t)
	t.Setenv("DELIVERY_HTTP_ADDR", address)
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(workerCtx, []string{"serve"}) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(15 * time.Second):
			t.Error("Delivery failed to drain")
		}
	}()
	waitFor := func(label string, check func(context.Context) (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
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
	httpClient := &http.Client{Timeout: time.Second}
	waitFor("Delivery readiness", func(ctx context.Context) (bool, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/readyz", nil)
		if err != nil {
			return false, err
		}
		res, err := httpClient.Do(req)
		if err != nil {
			return false, nil
		}
		res.Body.Close()
		return res.StatusCode == 204, nil
	})
	gateway := testutil.StartGateway(t, ctx, "http://"+address, tokens.PublicKey)
	driverA := "00000000-0000-4000-8000-000000000201"
	driverB := "00000000-0000-4000-8000-000000000202"
	tokenA, err := tokens.Issue(driverA, auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	tokenB, err := tokens.Issue(driverB, auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := tokens.Issue(uuid.NewString(), auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	type driverView struct {
		DriverID       string     `json:"driverId"`
		ZoneID         string     `json:"zoneId"`
		Status         string     `json:"status"`
		Version        int64      `json:"version"`
		AvailableSince *time.Time `json:"availableSince"`
	}
	availability := func(token, body string, want int) driverView {
		t.Helper()
		method := http.MethodPut
		if body == "" {
			method = http.MethodGet
		}
		req, err := http.NewRequestWithContext(ctx, method, gateway+"/driver/availability", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-User-ID", driverB)
		req.Header.Set("X-Request-ID", "fixture-availability")
		req.Header.Set("X-Correlation-ID", "fixture-driver-correlation")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("availability status %d want %d", resp.StatusCode, want)
		}
		var result driverView
		if want == 200 {
			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	availability(tokens.Valid, "", 403)
	availability(unknown, "", 404)
	own := availability(tokenA, "", 200)
	if own.DriverID != driverA || own.Status != "OFFLINE" || own.ZoneID != "A" || own.Version != 1 {
		t.Fatalf("unexpected own status %+v", own)
	}
	availability(tokens.Valid, `{"status":"AVAILABLE"}`, 403)
	availability(unknown, `{"status":"AVAILABLE"}`, 404)
	availability(tokenA, `{"status":"AVAILABLE","driverId":"`+driverB+`"}`, 400)
	first := availability(tokenA, `{"status":"AVAILABLE"}`, 200)
	if first.DriverID != driverA || first.ZoneID != "A" || first.Status != "AVAILABLE" || first.AvailableSince == nil {
		t.Fatalf("A availability %+v", first)
	}
	current := availability(tokenA, "", 200)
	if current.DriverID != driverA || current.Version != first.Version || current.Status != first.Status {
		t.Fatalf("unexpected current availability %+v", current)
	}
	repeat := availability(tokenA, `{"status":"AVAILABLE"}`, 200)
	if repeat.AvailableSince == nil || !repeat.AvailableSince.Equal(*first.AvailableSince) {
		t.Fatal("availability retry changed FIFO timestamp")
	}
	var statusEvents int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_kind='driver' AND aggregate_id=$1 AND order_id IS NULL AND partition_key=$2", driverA, driverA).Scan(&statusEvents); err != nil || statusEvents != 1 {
		t.Fatalf("expected one status event for repeated availability, got %d: %v", statusEvents, err)
	}
	var statusB string
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM driver_availability WHERE driver_id=$1", driverB).Scan(&statusB); err != nil || statusB != "OFFLINE" {
		t.Fatal("forged availability changed B")
	}
	second := availability(tokenB, `{"status":"AVAILABLE"}`, 200)
	if second.DriverID != driverB || second.ZoneID != "B" || second.Status != "AVAILABLE" {
		t.Fatalf("B availability %+v", second)
	}
	offline := availability(tokenA, `{"status":"OFFLINE"}`, 200)
	if offline.Status != "OFFLINE" || offline.AvailableSince != nil {
		t.Fatal("offline did not release availability")
	}
	availability(tokenA, `{"status":"BUSY"}`, 422)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	raw, err := os.ReadFile("testdata/delivery-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	request, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(topic string, event events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(event.OrderID), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	publish(events.OrderTopic, request)
	waitFor("waiting delivery", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM deliveries").Scan(&count)
		return count == 1, err
	})
	var deliveryID, ref uuid.UUID
	var status, pickup, pickupZone, destinationZone string
	var created, deadline time.Time
	var version, routeVersion int64
	if err := database.Runtime.QueryRow(ctx, "SELECT id,delivery_ref,status,version,pickup_id,pickup_zone,destination_zone,route_version,created_at,dispatch_deadline FROM deliveries WHERE order_id=$1", request.OrderID).Scan(&deliveryID, &ref, &status, &version, &pickup, &pickupZone, &destinationZone, &routeVersion, &created, &deadline); err != nil {
		t.Fatal(err)
	}
	if deliveryID == uuid.Nil || ref.String() != "00000000-0000-4000-8000-000000002103" || status != "WAITING_FOR_DRIVER" || version != 1 || pickup != "REST_01" || pickupZone != "A" || destinationZone != "B" || routeVersion != 1 || deadline.Sub(created) != 5*time.Minute || created.Equal(request.OccurredAt) {
		t.Fatal("incorrect intake snapshot/deadline")
	}
	publish(events.OrderTopic, request)
	replay := request
	replay.EventID = uuid.NewString()
	publish(events.OrderTopic, replay)
	conflict := request
	conflict.EventID = uuid.NewString()
	conflict.Payload = json.RawMessage(`{"pickupId":"REST_01","pickupZone":"A","destinationZone":"A","routeVersion":1,"deliveryRef":"00000000-0000-4000-8000-000000002103"}`)
	publish(events.OrderTopic, conflict)
	// The opaque reference can only identify one delivery across all orders.
	otherOrder := request
	otherOrder.EventID = uuid.NewString()
	otherOrder.OrderID = uuid.NewString()
	otherOrder.AggregateID = otherOrder.OrderID
	otherOrder.PartitionKey = otherOrder.OrderID
	publish(events.OrderTopic, otherOrder)
	foodReady := request
	foodReady.EventID = uuid.NewString()
	foodReady.EventType = "restaurant.food-ready"
	foodReady.Producer = "restaurant-service"
	foodReady.OrderID = uuid.NewString()
	foodReady.PartitionKey = foodReady.OrderID
	foodReady.AggregateID = "fixture-ticket"
	foodReady.Payload = json.RawMessage(`{"ticketId":"fixture-ticket","restaurantId":"fixture-restaurant","ticketVersion":4}`)
	publish(events.RestaurantTopic, foodReady)
	waitFor("duplicate receipts and conflict diagnostic", func(ctx context.Context) (bool, error) {
		var receipts, diagnostics int
		err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM processed_events),(SELECT count(*) FROM delivery_diagnostics)").Scan(&receipts, &diagnostics)
		return receipts == 4 && diagnostics == 2, err
	})
	var deliveries, history, outbox int
	var currentDeadline time.Time
	if err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM deliveries),(SELECT count(*) FROM delivery_status_history),(SELECT count(*) FROM outbox_events WHERE aggregate_kind='delivery'),dispatch_deadline FROM deliveries WHERE id=$1", deliveryID).Scan(&deliveries, &history, &outbox, &currentDeadline); err != nil || deliveries != 1 || history != 1 || outbox != 0 || !currentDeadline.Equal(deadline) {
		t.Fatalf("duplicate intake effects %d %d %d %v", deliveries, history, outbox, err)
	}
	if err := run(ctx, []string{"migrate"}); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"seed-drivers"}); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM driver_availability WHERE driver_id=$1", driverB).Scan(&statusB); err != nil || statusB != "AVAILABLE" {
		t.Fatal("seed replay reset driver state")
	}
	t.Log("seeded driver identities/zones, signed own availability and stable FIFO timestamp, rejected forged identity, one waiting delivery and absolute deadline across replays, no food-ready dispatch")
	// D02 wires the matching loop into the same service. Once the eligible
	// driver becomes available, verify the worker reserves and publishes.
	availability(tokenA, `{"status":"AVAILABLE"}`, 200)
	waitFor("published offer from live matcher", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM delivery_offers o JOIN driver_availability a ON a.current_offer_id=o.id JOIN deliveries d ON d.id=o.delivery_id JOIN outbox_events e ON e.aggregate_id=o.id WHERE o.driver_id=$1 AND o.status='PENDING' AND a.status='OFFERED' AND d.status='WAITING_FOR_DRIVER' AND e.published_at IS NOT NULL`, driverA).Scan(&count)
		return count == 1, err
	})
	t.Log("running Delivery service automatically reserved eligible driver and published offer through outbox")
}
