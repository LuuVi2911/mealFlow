package application_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	deliverycontract "github.com/LuuVi2911/mealFlow/contracts/delivery/v1"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/api"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDriverFulfilment(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.DeliveryTopic)
	var instant atomic.Int64
	instant.Store(time.Now().UTC().Truncate(time.Microsecond).UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	a, b := uuid.New(), uuid.New()
	availability := application.NewAvailability(database.Store, clock)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: a, ZoneID: "A"}, {DriverID: b, ZoneID: "B"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := availability.Set(ctx, a, domain.Available); err != nil {
		t.Fatal(err)
	}
	intake := application.NewIntake(database.Store, clock)
	matcher := application.NewMatcher(database.Store, clock)
	consent := application.NewConsent(database.Store, clock)
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	workerCtx, stop := context.WithCancel(ctx)
	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- messaging.RunDelivery(workerCtx, brokers, []string{events.OrderTopic}, intake.Consume)
	}()
	defer func() {
		stop()
		if err := <-consumerDone; err != nil {
			t.Error(err)
		}
	}()
	waitFor := func(label string, check func() (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			ok, err := check()
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				return
			}
			select {
			case <-deadline.Done():
				t.Fatalf("timed out waiting for %s", label)
			case <-ticker.C:
			}
		}
	}
	type fixture struct {
		order, delivery, assignment, ref uuid.UUID
		correlation                      string
	}
	assign := func() fixture {
		t.Helper()
		now, _ := clock(ctx, nil)
		f := fixture{order: uuid.New(), ref: uuid.New(), correlation: uuid.NewString()}
		payload, err := json.Marshal(domain.DeliveryRequest{PickupID: "REST_01", PickupZone: "A", DestinationZone: "B", RouteVersion: 1, DeliveryRef: f.ref})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.delivery-requested", EventVersion: 1, OccurredAt: now, Producer: "order-service", AggregateID: f.order.String(), AggregateVersion: 4, OrderID: f.order.String(), PartitionKey: f.order.String(), CorrelationID: f.correlation, CausationID: uuid.NewString(), Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(f.order.String()), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		waitFor("intake", func() (bool, error) {
			var count int
			err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE order_id=$1", f.order).Scan(&count)
			return count == 1, err
		})
		if err := database.Runtime.QueryRow(ctx, "SELECT id FROM deliveries WHERE order_id=$1", f.order).Scan(&f.delivery); err != nil {
			t.Fatal(err)
		}
		matched, err := matcher.MatchOne(ctx)
		if err != nil || !matched {
			t.Fatalf("match: %t %v", matched, err)
		}
		var offer uuid.UUID
		if err := database.Runtime.QueryRow(ctx, "SELECT id FROM delivery_offers WHERE delivery_id=$1 AND driver_id=$2 AND status='PENDING'", f.delivery, a).Scan(&offer); err != nil {
			t.Fatal(err)
		}
		if _, err := consent.Decide(ctx, a, offer, "accept", ""); err != nil {
			t.Fatal(err)
		}
		if err := database.Runtime.QueryRow(ctx, "SELECT id FROM assignments WHERE delivery_id=$1", f.delivery).Scan(&f.assignment); err != nil {
			t.Fatal(err)
		}
		return f
	}
	grant := func(f fixture, assignment uuid.UUID, eventID string) {
		t.Helper()
		now, _ := clock(ctx, nil)
		payload, err := json.Marshal(map[string]string{"deliveryId": f.delivery.String(), "assignmentId": assignment.String()})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: eventID, EventType: "order.pickup-authorized", EventVersion: 1, OccurredAt: now, Producer: "order-service", AggregateID: f.order.String(), AggregateVersion: 5, OrderID: f.order.String(), PartitionKey: f.order.String(), CorrelationID: f.correlation, CausationID: "fixture-ready", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(f.order.String()), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		waitFor("grant receipt", func() (bool, error) {
			var count int
			err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM processed_events WHERE event_id=$1", eventID).Scan(&count)
			return count == 1, err
		})
	}
	var detailReads atomic.Int64
	orderMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-order-details" {
			w.WriteHeader(401)
			return
		}
		path, ok := strings.CutPrefix(r.URL.Path, "/internal/orders/")
		path, okSuffix := strings.CutSuffix(path, "/delivery-details")
		orderID, err := uuid.Parse(path)
		if !ok || !okSuffix || err != nil || r.Method != http.MethodGet {
			w.WriteHeader(400)
			return
		}
		ref, err := uuid.Parse(r.URL.Query().Get("deliveryRef"))
		if err != nil {
			w.WriteHeader(400)
			return
		}
		detailReads.Add(1)
		_ = json.NewEncoder(w).Encode(deliverycontract.Details{OrderID: orderID, DeliveryRef: ref, DestinationID: "HOME_02", Instructions: "synthetic blue door"})
	}))
	defer orderMock.Close()
	details, err := application.NewDetailsClient(orderMock.URL, "fixture-order-details")
	if err != nil {
		t.Fatal(err)
	}
	fulfilment := application.NewFulfilment(database.Store, details, clock)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	api.RegisterFulfilment(router, fulfilment, verifier)
	server := httptest.NewServer(router)
	defer server.Close()
	gateway := testutil.StartGateway(t, ctx, server.URL, tokens.PublicKey)
	tokenA, err := tokens.Issue(a.String(), auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	tokenB, err := tokens.Issue(b.String(), auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	call := func(method, path, token, key, body string, want int) json.RawMessage {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, gateway+path, bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(response.Body).Decode(&raw); err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != want {
			t.Fatalf("%s %s: got %d want %d %s", method, path, response.StatusCode, want, raw)
		}
		return raw
	}
	first := assign()
	path := "/driver/deliveries/" + first.delivery.String() + "/"
	call("GET", "/driver/delivery", tokenB, "", "", 404)
	if detailReads.Load() != 0 {
		t.Fatal("wrong driver reached private read")
	}
	result := call("GET", "/driver/delivery", tokenA, "", "", 200)
	if !bytes.Contains(result, []byte("synthetic blue door")) || !bytes.Contains(result, []byte("HOME_02")) {
		t.Fatal("assigned driver missing private details")
	}
	call("POST", path+"pickup", tokenA, "", "", 409)
	call("POST", path+"pickup", tokenB, "", "", 404)
	instant.Add((5 * time.Minute).Microseconds())
	if alerted, err := fulfilment.AlertOne(ctx, 5*time.Minute); err != nil || !alerted {
		t.Fatalf("stall alert %t %v", alerted, err)
	}
	if alerted, err := fulfilment.AlertOne(ctx, 5*time.Minute); err != nil || alerted {
		t.Fatalf("duplicate alert %t %v", alerted, err)
	}
	call("POST", path+"pickup", tokenA, "", "", 409)
	grant(first, uuid.New(), uuid.NewString())
	call("POST", path+"pickup", tokenA, "", "", 409)
	eventID := uuid.NewString()
	grant(first, first.assignment, eventID)
	grant(first, first.assignment, eventID)
	grant(first, first.assignment, uuid.NewString())
	var grants int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM pickup_permissions WHERE assignment_id=$1 AND revoked_at IS NULL", first.assignment).Scan(&grants); err != nil || grants != 1 {
		t.Fatalf("grants=%d %v", grants, err)
	}
	call("POST", path+"start", tokenA, "", "", 409)
	call("POST", path+"pickup", tokenA, "pickup", "", 200)
	call("POST", path+"start", tokenA, "start", "", 200)
	completed := call("POST", path+"complete", tokenA, "complete", "", 200)
	if replay := call("POST", path+"complete", tokenA, "complete", "", 200); string(replay) != string(completed) {
		t.Fatal("completion replay changed result")
	}
	call("POST", path+"complete", tokenA, "another-key", "", 409)
	call("GET", "/driver/delivery", tokenA, "", "", 404)
	checkTerminal(t, ctx, database, first.delivery, first.assignment, a, "DELIVERED", 0)

	pre := assign()
	path = "/driver/deliveries/" + pre.delivery.String() + "/"
	grant(pre, first.assignment, uuid.NewString())
	call("POST", path+"pickup", tokenA, "", "", 409)
	call("POST", path+"fail", tokenA, "", "{\"reason\":\"VEHICLE_FAILURE\"}", 200)
	checkTerminal(t, ctx, database, pre.delivery, pre.assignment, a, "FAILED", 0)
	post := assign()
	path = "/driver/deliveries/" + post.delivery.String() + "/"
	grant(post, post.assignment, uuid.NewString())
	call("POST", path+"pickup", tokenA, "", "", 200)
	failure := call("POST", path+"fail", tokenA, "failure", `{"reason":"VEHICLE_FAILURE"}`, 200)
	if replay := call("POST", path+"fail", tokenA, "failure", `{"reason":"VEHICLE_FAILURE"}`, 200); string(replay) != string(failure) {
		t.Fatal("failure replay changed result")
	}
	call("POST", path+"fail", tokenA, "failure", `{"reason":"OTHER_FAILURE"}`, 409)
	call("POST", path+"pickup", tokenA, "new-pickup", "", 409)
	checkTerminal(t, ctx, database, post.delivery, post.assignment, a, "FAILED", 1)
	var stage, reason string
	var picked bool
	if err := database.Runtime.QueryRow(ctx, `SELECT convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'stage',convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'reason',(convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'pickupOccurred')::boolean FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='delivery.failed'`, post.delivery).Scan(&stage, &reason, &picked); err != nil || stage != "PICKED_UP" || reason != "VEHICLE_FAILURE" || !picked {
		t.Fatalf("post failure %s %s %t %v", stage, reason, picked, err)
	}
	if err := database.Runtime.QueryRow(ctx, `SELECT convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'stage',convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'reason',(convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'pickupOccurred')::boolean FROM outbox_events WHERE aggregate_id=$1 AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='delivery.failed'`, pre.delivery).Scan(&stage, &reason, &picked); err != nil || stage != "DRIVER_ASSIGNED" || reason != "VEHICLE_FAILURE" || picked {
		t.Fatalf("pre failure %s %s %t %v", stage, reason, picked, err)
	}
	var reviews, alerts int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM review_entries WHERE delivery_id=$1 AND stage='PICKED_UP' AND reason='VEHICLE_FAILURE'),(SELECT count(*) FROM stall_alerts WHERE assignment_id=$2)`, post.delivery, first.assignment).Scan(&reviews, &alerts); err != nil || reviews != 1 || alerts != 1 {
		t.Fatalf("review/alert rows %d %d %v", reviews, alerts, err)
	}
	verifyFulfilmentEvents(t, ctx, database, brokers, first.delivery, pre.delivery, post.delivery)
	t.Log("assignment-scoped details, wrong driver denial, grant replay, alert only, legal fulfilment, terminal release and pre/post failure review")
}

func checkTerminal(t *testing.T, ctx context.Context, database *testutil.Database, delivery, assignment, driver uuid.UUID, want string, wantReviews int) {
	t.Helper()
	var status, availability string
	var released bool
	var live, reviews, history int
	var version int64
	if err := database.Runtime.QueryRow(ctx, `SELECT d.status,d.version,a.status,s.released_at IS NOT NULL,(SELECT count(*) FROM pickup_permissions WHERE assignment_id=s.id AND revoked_at IS NULL),(SELECT count(*) FROM review_entries WHERE delivery_id=d.id),(SELECT count(*) FROM delivery_status_history WHERE delivery_id=d.id AND status=$4) FROM deliveries d JOIN assignments s ON s.delivery_id=d.id JOIN driver_availability a ON a.driver_id=s.driver_id WHERE d.id=$1 AND s.id=$2 AND a.driver_id=$3`, delivery, assignment, driver, want).Scan(&status, &version, &availability, &released, &live, &reviews, &history); err != nil {
		t.Fatal(err)
	}
	if status != want || availability != "AVAILABLE" || !released || live != 0 || reviews != wantReviews || history != 1 {
		t.Fatalf("terminal state %s %s released=%t live=%d reviews=%d history=%d", status, availability, released, live, reviews, history)
	}
	t.Logf("terminal delivery=%s driver=%s assignment=%s status=%s version=%d availability=%s released=%t live_grants=%d reviews=%d",
		delivery, driver, assignment, status, version, availability, released, live, reviews)
}

func verifyFulfilmentEvents(t *testing.T, ctx context.Context, database *testutil.Database, brokers []string, delivered, pre, post uuid.UUID) {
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
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.DeliveryTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	fetchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	seen := make(map[string]bool)
	transitions := make(map[string]int64)
	failures := make(map[string]domain.DeliveryFailed)
	for len(seen) < count {
		fetched := consumer.PollFetches(fetchCtx)
		if err := fetched.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetched.Records() {
			event, _, err := events.Decode(record.Value)
			if err != nil {
				t.Fatal(err)
			}
			if string(record.Key) != event.PartitionKey || seen[event.EventID] || bytes.Contains(record.Value, []byte("synthetic blue door")) || bytes.Contains(record.Value, []byte("HOME_02")) {
				t.Fatal("wrong key, duplicate event or private delivery details in event")
			}
			seen[event.EventID] = true
			if event.AggregateID == delivered.String() {
				transitions[event.EventType] = event.AggregateVersion
			}
			if event.EventType == "delivery.failed" {
				var failure domain.DeliveryFailed
				if err := json.Unmarshal(event.Payload, &failure); err != nil {
					t.Fatal(err)
				}
				failures[event.AggregateID] = failure
			}
		}
	}
	if transitions["delivery.order-picked-up"] != 3 || transitions["delivery.started"] != 4 || transitions["delivery.completed"] != 5 || len(failures) != 2 || failures[pre.String()].PickupOccurred || !failures[post.String()].PickupOccurred {
		t.Fatalf("wrong published fulfilment events: %v %v", transitions, failures)
	}
	t.Logf("Validated %d unique real Kafka events, versions 3–5, pre/post failure flags and no private fields", count)
}
