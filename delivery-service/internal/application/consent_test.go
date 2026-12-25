package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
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

func TestOfferConsentAndExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	var instant atomic.Int64
	instant.Store(time.Now().UTC().Truncate(time.Microsecond).UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	advance := func(d time.Duration) { instant.Add(d.Microseconds()) }
	a, b := uuid.New(), uuid.New()
	availability := application.NewAvailability(database.Store, clock)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: a, ZoneID: "A"}, {DriverID: b, ZoneID: "A"}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{a, b} {
		if _, err := availability.Set(ctx, id, domain.Available); err != nil {
			t.Fatal(err)
		}
		advance(time.Second)
	}
	consent := application.NewConsent(database.Store, clock)
	matcher := application.NewMatcher(database.Store, clock)
	intake := application.NewIntake(database.Store, clock)
	var offset int64
	create := func() (uuid.UUID, uuid.UUID, time.Time) {
		t.Helper()
		now, _ := clock(ctx, nil)
		order := uuid.New()
		payload, err := json.Marshal(domain.DeliveryRequest{PickupID: "REST_01", PickupZone: "A", DestinationZone: "B", RouteVersion: 1, DeliveryRef: uuid.New()})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.delivery-requested", EventVersion: 1, OccurredAt: now, Producer: "order-service", AggregateID: order.String(), AggregateVersion: 4, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: uuid.NewString(), CausationID: uuid.NewString(), Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := intake.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Key: []byte(order.String()), Value: raw, Offset: offset}); err != nil {
			t.Fatal(err)
		}
		offset++
		var delivery uuid.UUID
		var deadline time.Time
		if err := database.Runtime.QueryRow(ctx, "SELECT id,dispatch_deadline FROM deliveries WHERE order_id=$1", order).Scan(&delivery, &deadline); err != nil {
			t.Fatal(err)
		}
		return delivery, order, deadline
	}
	reserve := func(delivery, driver uuid.UUID) (uuid.UUID, time.Time) {
		t.Helper()
		matched, err := matcher.MatchOne(ctx)
		if err != nil || !matched {
			t.Fatalf("match: %t %v", matched, err)
		}
		var offer, gotDriver uuid.UUID
		var expires time.Time
		if err := database.Runtime.QueryRow(ctx, "SELECT id,driver_id,expires_at FROM delivery_offers WHERE delivery_id=$1 AND status='PENDING'", delivery).Scan(&offer, &gotDriver, &expires); err != nil || gotDriver != driver {
			t.Fatalf("offer driver %s wanted %s: %v", gotDriver, driver, err)
		}
		return offer, expires
	}
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	api.RegisterAvailability(router, availability, verifier)
	api.RegisterOffers(router, consent, verifier)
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
	call := func(method, path, token, key string, want int) json.RawMessage {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, method, gateway+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			request.Header.Set("Idempotency-Key", key)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(response.Body).Decode(&raw); err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != want {
			t.Fatalf("%s %s got %d want %d: %s", method, path, response.StatusCode, want, raw)
		}
		return raw
	}
	delivery, _, deadline := create()
	offerA, _ := reserve(delivery, a)
	var list []domain.OfferCreated
	if err := json.Unmarshal(call("GET", "/driver/offers", tokenA, "", 200), &list); err != nil || len(list) != 1 || list[0].OfferID != offerA {
		t.Fatalf("own offer list %v %v", list, err)
	}
	if err := json.Unmarshal(call("GET", "/driver/offers", tokenB, "", 200), &list); err != nil || len(list) != 0 {
		t.Fatalf("other offer visible %v %v", list, err)
	}
	call("POST", "/driver/offers/"+offerA.String()+"/accept", tokenB, "forged", 404)
	declined := call("POST", "/driver/offers/"+offerA.String()+"/decline", tokenA, "decline", 200)
	if replay := call("POST", "/driver/offers/"+offerA.String()+"/decline", tokenA, "decline", 200); string(replay) != string(declined) {
		t.Fatal("decline replay changed response")
	}
	offerB, _ := reserve(delivery, b)
	accepted := call("POST", "/driver/offers/"+offerB.String()+"/accept", tokenB, "accept", 200)
	call("POST", "/driver/offers/"+offerB.String()+"/decline", tokenB, "accept", 409)
	instant.Store(deadline.UnixMicro())
	if replay := call("POST", "/driver/offers/"+offerB.String()+"/accept", tokenB, "accept", 200); string(replay) != string(accepted) {
		t.Fatal("accept replay after deadline changed response")
	}
	if _, err := availability.Set(ctx, b, domain.Offline); !errors.Is(err, domain.ErrAvailabilityConflict) {
		t.Fatalf("busy offline: %v", err)
	}
	assertDecision(t, ctx, database, delivery, b, "DRIVER_ASSIGNED", "BUSY", 1, "delivery.driver-assigned")

	expired, _, searchDeadline := create()
	offer, expires := reserve(expired, a)
	instant.Store(expires.UnixMicro())
	if err := json.Unmarshal(call("GET", "/driver/offers", tokenA, "", 200), &list); err != nil || len(list) != 0 {
		t.Fatalf("expired offer visible before worker: %v %v", list, err)
	}
	// Hold the accept transaction after it acquires all three row locks.
	// The expiry worker races on a separate connection and skips the lock.
	locked := make(chan struct{}, 1)
	release := make(chan struct{})
	acceptDone := make(chan error, 1)
	barrierClock := func(ctx context.Context, q *db.Queries) (time.Time, error) {
		locked <- struct{}{}
		select {
		case <-release:
			return clock(ctx, q)
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		}
	}
	go func() {
		_, err := application.NewConsent(database.Store, barrierClock).Decide(ctx, a, offer, "accept", "")
		acceptDone <- err
	}()
	select {
	case <-locked:
	case err := <-acceptDone:
		t.Fatalf("accept before barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	changed, err := application.NewConsent(database.Store, clock).ExpireOne(ctx)
	close(release)
	if acceptErr := <-acceptDone; !errors.Is(acceptErr, domain.ErrOfferConflict) || err != nil || changed {
		t.Fatalf("expiry/accept contention: %t %v %v", changed, err, acceptErr)
	}
	if _, err := consent.ExpireOne(ctx); err != nil {
		t.Fatal(err)
	}
	assertDecision(t, ctx, database, expired, a, "WAITING_FOR_DRIVER", "AVAILABLE", 0, "")
	var offerStatus string
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM delivery_offers WHERE id=$1", offer).Scan(&offerStatus); err != nil || offerStatus != "EXPIRED" {
		t.Fatalf("expiry state %s %v", offerStatus, err)
	}
	call("POST", "/driver/offers/"+offer.String()+"/accept", tokenA, "late", 409)
	instant.Store(searchDeadline.UnixMicro())
	// New worker instance represents restart. No in-memory scheduled timer is needed.
	if changed, err := application.NewConsent(database.Store, clock).ExpireOne(ctx); err != nil || !changed {
		t.Fatalf("deadline recovery %t %v", changed, err)
	}
	if _, err := consent.ExpireOne(ctx); err != nil {
		t.Fatal(err)
	}
	assertDecision(t, ctx, database, expired, a, "FAILED", "AVAILABLE", 0, "delivery.failed")

	offlineDelivery, _, offlineDeadline := create()
	offlineOffer, _ := reserve(offlineDelivery, a)
	// Offline acquires the delivery, driver and offer locks first; the accept
	// transaction blocks on the delivery row until the revocation commits.
	locked = make(chan struct{}, 1)
	release = make(chan struct{})
	offlineDone := make(chan error, 1)
	go func() {
		_, err := application.NewAvailability(database.Store, barrierClock).Set(ctx, a, domain.Offline)
		offlineDone <- err
	}()
	select {
	case <-locked:
	case err := <-offlineDone:
		t.Fatalf("offline before barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() { _, err := consent.Decide(ctx, a, offlineOffer, "accept", ""); acceptDone <- err }()
	waitCtx, done := context.WithTimeout(ctx, 5*time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var waitErr error
	waiting := false
	for !waiting && waitErr == nil {
		var count int
		waitErr = database.Runtime.QueryRow(waitCtx, `SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockDelivery%'`).Scan(&count)
		waiting = count > 0
		if !waiting && waitErr == nil {
			select {
			case <-ticker.C:
			case <-waitCtx.Done():
				waitErr = waitCtx.Err()
			}
		}
	}
	done()
	close(release)
	offlineErr, acceptErr := <-offlineDone, <-acceptDone
	if waitErr != nil || !waiting || offlineErr != nil || !errors.Is(acceptErr, domain.ErrOfferConflict) {
		t.Fatalf("offline contention: %t %v %v %v", waiting, waitErr, offlineErr, acceptErr)
	}
	assertDecision(t, ctx, database, offlineDelivery, a, "WAITING_FOR_DRIVER", "OFFLINE", 0, "")
	call("POST", "/driver/offers/"+offlineOffer.String()+"/accept", tokenA, "revoked", 409)
	// A fresh driver gets the retry near the search deadline. A stale
	// command for A must leave this newer reservation intact. Restart the
	// actual worker after the capped offer and dispatch clocks both expire.
	c := uuid.New()
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: c, ZoneID: "A"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := availability.Set(ctx, c, domain.Available); err != nil {
		t.Fatal(err)
	}
	instant.Store(offlineDeadline.Add(-10 * time.Second).UnixMicro())
	newOffer, capped := reserve(offlineDelivery, c)
	if !capped.Equal(offlineDeadline) {
		t.Fatal("offer not capped at dispatch deadline")
	}
	call("POST", "/driver/offers/"+offlineOffer.String()+"/accept", tokenA, "stale", 409)
	instant.Store(offlineDeadline.UnixMicro())
	workerCtx, stop := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- application.NewConsent(database.Store, clock).Run(workerCtx) }()
	defer func() {
		stop()
		if err := <-workerDone; err != nil {
			t.Error(err)
		}
	}()
	for {
		var status string
		if err := database.Runtime.QueryRow(ctx, "SELECT status FROM deliveries WHERE id=$1", offlineDelivery).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status == "FAILED" {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	assertDecision(t, ctx, database, offlineDelivery, c, "FAILED", "AVAILABLE", 0, "delivery.failed")
	if err := database.Runtime.QueryRow(ctx, "SELECT status FROM delivery_offers WHERE id=$1", newOffer).Scan(&offerStatus); err != nil || offerStatus != "REVOKED" {
		t.Fatalf("deadline offer %s %v", offerStatus, err)
	}
	verifyConsentEvents(t, ctx, database, delivery, offerB, b, offlineDelivery)
	t.Log("decline A then B accepted; replay protected; equality expiry and offline races serialized; restart recovered absolute NO_DRIVER deadline")
}

func assertDecision(t *testing.T, ctx context.Context, database *testutil.Database, delivery, driver uuid.UUID, wantDelivery, wantDriver string, wantAssignments int, eventType string) {
	t.Helper()
	var status, availability string
	var assignments, pending, eventsCount int
	var version int64
	if err := database.Runtime.QueryRow(ctx, `SELECT d.status,d.version,a.status,(SELECT count(*) FROM assignments WHERE delivery_id=d.id),(SELECT count(*) FROM delivery_offers WHERE delivery_id=d.id AND status='PENDING'),(SELECT count(*) FROM outbox_events WHERE aggregate_kind='delivery' AND aggregate_id=d.id AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'=$3) FROM deliveries d CROSS JOIN driver_availability a WHERE d.id=$1 AND a.driver_id=$2 AND a.current_offer_id IS NULL`, delivery, driver, eventType).Scan(&status, &version, &availability, &assignments, &pending, &eventsCount); err != nil {
		t.Fatal(err)
	}
	wantEvents := 0
	if eventType != "" {
		wantEvents = 1
	}
	if status != wantDelivery || availability != wantDriver || assignments != wantAssignments || pending != 0 || eventsCount != wantEvents {
		t.Fatalf("state %s %s assignments=%d pending=%d events=%d", status, availability, assignments, pending, eventsCount)
	}
	t.Logf("consent delivery=%s driver=%s status=%s version=%d availability=%s assignments=%d pending_offers=%d events=%d",
		delivery, driver, status, version, availability, assignments, pending, eventsCount)
}

func verifyConsentEvents(t *testing.T, ctx context.Context, database *testutil.Database, assignedDelivery, offer, driver, failedDelivery uuid.UUID) {
	t.Helper()
	var count int
	var assignment, offerEvent uuid.UUID
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM outbox_events),a.id,e.event_id FROM assignments a JOIN outbox_events e ON e.aggregate_id=a.offer_id WHERE a.delivery_id=$1 AND a.offer_id=$2`, assignedDelivery, offer).Scan(&count, &assignment, &offerEvent); err != nil {
		t.Fatal(err)
	}
	brokers := testutil.KafkaBrokers(t, ctx, events.DeliveryTopic)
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
	foundAssignment, foundFailure := false, false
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
			if string(record.Key) != event.PartitionKey || seen[event.EventID] {
				t.Fatal("wrong key or duplicate published event")
			}
			seen[event.EventID] = true
			if event.AggregateID == assignedDelivery.String() && event.EventType == "delivery.driver-assigned" {
				var payload domain.DriverAssigned
				if err := json.Unmarshal(event.Payload, &payload); err != nil {
					t.Fatal(err)
				}
				if event.CausationID != offerEvent.String() || event.AggregateVersion != 2 || payload.AssignmentID != assignment || payload.DriverID != driver || payload.DeliveryID != assignedDelivery {
					t.Fatal("assignment event mismatch")
				}
				foundAssignment = true
			}
			if event.AggregateID == failedDelivery.String() && event.EventType == "delivery.failed" {
				var payload domain.DeliveryFailed
				if err := json.Unmarshal(event.Payload, &payload); err != nil {
					t.Fatal(err)
				}
				if event.AggregateVersion != 2 || payload.DeliveryID != failedDelivery || payload.AssignmentID != nil || payload.Stage != "WAITING_FOR_DRIVER" || payload.Reason != "NO_DRIVER" || payload.PickupOccurred {
					t.Fatal("failure event mismatch")
				}
				foundFailure = true
			}
		}
	}
	if !foundAssignment || !foundFailure {
		t.Fatal("missing assignment or failure event")
	}
	t.Logf("Published and validated %d unique order-keyed events including assignment causation and NO_DRIVER failure", count)
}
