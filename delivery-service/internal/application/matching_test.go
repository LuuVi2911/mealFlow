package application_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDispatchSkipsEmptyZone(t *testing.T) {
    t.Run("one worker",func(t *testing.T){checkEmptyZone(t,1)})
    t.Run("two workers",func(t *testing.T){checkEmptyZone(t,2)})
}

func checkEmptyZone(t *testing.T,workers int) {
    t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	now := time.Now().UTC().Truncate(time.Microsecond)
	clock := func(context.Context, *db.Queries) (time.Time, error) { return now, nil }
	driver := uuid.New()
	availability := application.NewAvailability(database.Store, clock)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: driver, ZoneID: "B"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := availability.Set(ctx, driver, domain.Available); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../cmd/delivery-service/testdata/delivery-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	intake := application.NewIntake(database.Store, clock)
	for offset := range 11 {
		zone := "A"
		if offset == 10 {
			zone = "B"
			now = now.Add(time.Millisecond)
		}
		event.EventID = uuid.NewString()
		event.OrderID = uuid.NewString()
		event.AggregateID = event.OrderID
		event.PartitionKey = event.OrderID
		event.Payload, err = json.Marshal(domain.DeliveryRequest{PickupID: "REST_01", PickupZone: zone, DestinationZone: "B", RouteVersion: 1, DeliveryRef: uuid.New()})
		if err != nil {
			t.Fatal(err)
		}
		value, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := intake.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: value, Offset: int64(offset)}); err != nil {
			t.Fatal(err)
		}
	}
	worker, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	done := make(chan error, workers)
    for range workers {
        go func() { done <- application.NewMatcher(database.Store, clock).Run(worker) }()
    }()
	ticker := time.NewTicker(20*time.Millisecond)
	defer ticker.Stop()
	for {
		var offered int
		if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM delivery_offers WHERE status='PENDING' AND driver_id=$1", driver).Scan(&offered); err != nil {
			t.Fatal(err)
		}
		if offered == 1 {
			stop()
			break
		}
		select {
		case <-worker.Done():
			t.Fatal("stocked zone waited three seconds behind empty zone")
		case <-ticker.C:
		}
	}
	for range workers {
        if err := <-done; err != nil {
            t.Fatal(err)
        }
    }
}

func TestDispatchContention(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	a, b := uuid.New(), uuid.New()
	created := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	now := created
	clock := func(context.Context, *db.Queries) (time.Time, error) { return now, nil }
	availability := application.NewAvailability(database.Store, clock)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: a, ZoneID: "A"}, {DriverID: b, ZoneID: "B"}}); err != nil {
		t.Fatal(err)
	}
	for _, driver := range []uuid.UUID{a, b} {
		if _, err := availability.Set(ctx, driver, domain.Available); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile("../../cmd/delivery-service/testdata/delivery-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	request, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	intake := application.NewIntake(database.Store, clock)
	add := func(offset int64) {
		t.Helper()
		request.EventID = uuid.NewString()
		request.OrderID = uuid.NewString()
		request.AggregateID = request.OrderID
		request.PartitionKey = request.OrderID
		request.Payload, err = json.Marshal(domain.DeliveryRequest{PickupID: "REST_01", PickupZone: "A", DestinationZone: "B", RouteVersion: 1, DeliveryRef: uuid.New()})
		if err != nil {
			t.Fatal(err)
		}
		bytes, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		if err := intake.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Key: []byte(request.OrderID), Value: bytes, Offset: offset}); err != nil {
			t.Fatal(err)
		}
	}
	add(0)
	hold, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(context.WithoutCancel(ctx))
	if _, err := hold.Exec(ctx, "SELECT 1 FROM driver_availability WHERE driver_id=$1 FOR UPDATE", a); err != nil {
		t.Fatal(err)
	}
	matcher := application.NewMatcher(database.Store, clock)
	if _, err := matcher.MatchOne(ctx); err != nil {
		t.Fatal(err)
	}
	var offers, waiting int
	var next time.Time
	if err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM delivery_offers),count(*),min(next_match_at) FROM deliveries WHERE status='WAITING_FOR_DRIVER'").Scan(&offers, &waiting, &next); err != nil {
		t.Fatal(err)
	}
	if offers != 0 || waiting != 1 || !next.After(created) {
		t.Fatalf("locked candidate produced unexpected state: offers=%d waiting=%d retry=%s", offers, waiting, next)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	add(1)
	now = created.Add(4*time.Minute + 50*time.Second)
	// Both workers pause after locking independent delivery rows, before candidate lookup.
	locked := make(chan struct{}, 2)
	release := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			calls := 0
			barrierClock := func(ctx context.Context, _ *db.Queries) (time.Time, error) {
				calls++
				if calls == 2 {
					locked <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						return time.Time{}, ctx.Err()
					}
				}
				return now, nil
			}
			_, err := application.NewMatcher(database.Store, barrierClock).MatchOne(ctx)
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-locked:
		case err := <-results:
			cancel()
			t.Fatalf("worker exited before barrier: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var offer, driver, delivery uuid.UUID
	var expiry, reserved time.Time
	var round int32
	if err := database.Runtime.QueryRow(ctx, "SELECT id,driver_id,delivery_id,expires_at,reserved_at,round_no FROM delivery_offers WHERE status='PENDING'").Scan(&offer, &driver, &delivery, &expiry, &reserved, &round); err != nil {
		t.Fatal(err)
	}
	var offered, idle, outbox int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM driver_availability WHERE driver_id=$1 AND status='OFFERED' AND current_offer_id=$2),(SELECT count(*) FROM driver_availability WHERE driver_id=$3 AND status='AVAILABLE'),(SELECT count(*) FROM delivery_offers),(SELECT count(*) FROM deliveries WHERE status='WAITING_FOR_DRIVER' AND version=1),(SELECT count(*) FROM outbox_events)`, a, offer, b).Scan(&offered, &idle, &offers, &waiting, &outbox); err != nil {
		t.Fatal(err)
	}
	if driver != a || offered != 1 || idle != 1 || offers != 1 || waiting != 2 || outbox != 4 || !reserved.Equal(now) || !expiry.Equal(created.Add(5*time.Minute)) || round != 1 {
		t.Fatalf("contention effects driver=%s offered=%d idle=%d offers=%d waiting=%d outbox=%d expiry=%s round=%d", driver, offered, idle, offers, waiting, outbox, expiry, round)
	}
	t.Logf("dispatch delivery=%s driver=%s offer=%s round=%d pending_offers=%d idle_drivers=%d waiting_deliveries=%d outbox=%d",
		delivery, driver, offer, round, offered, idle, waiting, outbox)
	verifyOfferPublished(t, ctx, database, offer, a, expiry)
	t.Log("locked driver deferred without failure; two independent delivery locks competed for A, one pending offer, three availability snapshots, B idle, both deliveries waiting, deadline capped")
}

func verifyOfferPublished(t *testing.T, ctx context.Context, database *testutil.Database, offer, driver uuid.UUID, expiry time.Time) {
	t.Helper()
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
	var envelope events.Envelope
	var offerKey string
	versions := make(map[string]int64)
	seen := make(map[string]bool)
	for len(seen) < 4 {
		fetch := consumer.PollFetches(fetchCtx)
		if err := fetch.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetch.Records() {
			event, _, err := events.Decode(record.Value)
			if err != nil || seen[event.EventID] || string(record.Key) != event.PartitionKey {
				t.Fatalf("invalid or duplicate published event: %v", err)
			}
			seen[event.EventID] = true
			if event.EventType == "delivery.driver-status-changed" {
				if event.AggregateVersion <= versions[event.AggregateID] {
					t.Fatal("driver versions out of order")
				}
				versions[event.AggregateID] = event.AggregateVersion
			} else {
				envelope = event
				offerKey = string(record.Key)
			}
		}
	}
	if len(versions) != 2 || versions[driver.String()] != 3 {
		t.Fatalf("wrong driver status versions %v", versions)
	}
	var payload struct {
		OfferID, DriverID           uuid.UUID
		PickupZone, DestinationZone string
		ExpiresAt                   time.Time
	}
	if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	var expectedOrder string
	if err := database.Runtime.QueryRow(ctx, "SELECT order_id::text FROM outbox_events WHERE aggregate_id=$1", offer).Scan(&expectedOrder); err != nil {
		t.Fatal(err)
	}
	if envelope.EventType != "delivery.offer-created" || envelope.AggregateID != offer.String() || envelope.AggregateVersion != 1 || envelope.OrderID != expectedOrder || offerKey != expectedOrder || payload.OfferID != offer || payload.DriverID != driver || payload.PickupZone != "A" || payload.DestinationZone != "B" || !payload.ExpiresAt.Equal(expiry) {
		t.Fatalf("wrong offer notification: %+v %+v", envelope, payload)
	}
}

func TestDispatchRound(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	now := time.Now().UTC().Truncate(time.Microsecond)
	clock := func(context.Context, *db.Queries) (time.Time, error) { return now, nil }
	a, b, c := uuid.New(), uuid.New(), uuid.New()
	availability := application.NewAvailability(database.Store, clock)
	if err := availability.Seed(ctx, []domain.DriverSeed{{DriverID: a, ZoneID: "A"}, {DriverID: b, ZoneID: "A"}, {DriverID: c, ZoneID: "A"}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{a, b, c} {
		if _, err := availability.Set(ctx, id, domain.Available); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
	}
	delivery, order := uuid.New(), uuid.New()
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,round_no,next_match_at) VALUES($1,$2,$3,'REST_01','A','B',1,'WAITING_FOR_DRIVER',1,$4,$5,'fixture','fixture',$6,1,$4)`, delivery, order, uuid.New(), now, now.Add(5*time.Minute), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	// A previously declined. The fixture establishes an attempted driver in
	// this round before the matching worker runs; D04 will own consent commands.
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at) VALUES($1,$2,$3,1,'DECLINED',2,$4,$5)`, uuid.New(), delivery, a, now.Add(-time.Second), now.Add(29*time.Second)); err != nil {
		t.Fatal(err)
	}
	matcher := application.NewMatcher(database.Store, clock)
	matched, err := matcher.MatchOne(ctx)
	if err != nil || !matched {
		t.Fatalf("matching: %t %v", matched, err)
	}
	var driver uuid.UUID
	var expiry time.Time
	if err := database.Runtime.QueryRow(ctx, `SELECT driver_id,expires_at FROM delivery_offers WHERE delivery_id=$1 AND status='PENDING'`, delivery).Scan(&driver, &expiry); err != nil {
		t.Fatal(err)
	}
	if driver != b || !expiry.Equal(now.Add(30*time.Second)) {
		t.Fatalf("wanted next FIFO driver and 30-second expiry: %s %s", driver, expiry)
	}
	matched, err = matcher.MatchOne(ctx)
	if err != nil || matched {
		t.Fatalf("second reservation for same delivery: %t %v", matched, err)
	}
	// A second delivery has exhausted its round among currently available
	// drivers. It must persist a backoff and eventually retry the earliest.
	second := uuid.New()
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,round_no,next_match_at) VALUES($1,$2,$3,'REST_01','A','B',1,'WAITING_FOR_DRIVER',1,$4,$5,'fixture','fixture',$6,1,$4)`, second, uuid.New(), uuid.New(), now, now.Add(5*time.Minute), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{a, c} {
		if _, err := database.Runtime.Exec(ctx, `INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at) VALUES($1,$2,$3,1,'DECLINED',2,$4,$5)`, uuid.New(), second, id, now.Add(-time.Second), now.Add(29*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if matched, err := matcher.MatchOne(ctx); err != nil || matched {
		t.Fatalf("exhausted round match: %t %v", matched, err)
	}
	var round int32
	var next time.Time
	if err := database.Runtime.QueryRow(ctx, `SELECT round_no,next_match_at FROM deliveries WHERE id=$1`, second).Scan(&round, &next); err != nil {
		t.Fatal(err)
	}
	if round != 2 || !next.After(now) {
		t.Fatalf("expected backed-off round 2, got %d %s", round, next)
	}
	if matched, err := matcher.MatchOne(ctx); err != nil || matched {
		t.Fatalf("matched before retry clock: %t %v", matched, err)
	}
	now = next
	if matched, err := matcher.MatchOne(ctx); err != nil || !matched {
		t.Fatalf("new round match: %t %v", matched, err)
	}
	if err := database.Runtime.QueryRow(ctx, `SELECT driver_id,round_no FROM delivery_offers WHERE delivery_id=$1 AND status='PENDING'`, second).Scan(&driver, &round); err != nil || driver != a || round != 2 {
		t.Fatalf("new round chose %s %d: %v", driver, round, err)
	}
	t.Log("prior round attempt excluded, earliest untried driver chosen, normal 30-second deadline and no second reservation")
}
