package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kmsg"
	"os"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDeliveryRedrive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	intake := application.NewIntake(database.Store, nil)
	raw, err := os.ReadFile("testdata/delivery-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	driver, delivery, offer, assignment := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	event.EventType = "order.pickup-authorized"
	event.Payload, err = json.Marshal(domain.PickupGrant{DeliveryID: delivery, AssignmentID: assignment})
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := events.Decode(raw); err != nil {
		t.Fatal(err)
	}
	produce := func(value []byte) *kgo.Record {
		t.Helper()
		rec := &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: value, Headers: []kgo.RecordHeader{{Key: "fixture", Value: []byte("original")}}}
		if err := producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	admin := func(query string) {
		t.Helper()
		if _, err := database.Admin.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	poll := func(handle messaging.RecordHandler) error {
		t.Helper()
		c, err := messaging.NewConsumer(brokers, messaging.DeliveryGroup, []string{events.OrderTopic}, handle)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.PollOnce(ctx, 1)
		return err
	}
	broken := produce([]byte{0xff})
	rec := produce(raw)
	admin("REVOKE INSERT ON delivery_diagnostics FROM delivery_runtime")
	if err := poll(intake.Consume); err == nil {
		t.Fatal("missing diagnostic storage accepted")
	}
	checkOffset(t, ctx, producer, broken, -1)
	admin("GRANT INSERT ON delivery_diagnostics TO delivery_runtime")
	if err := poll(intake.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, broken, broken.Offset+1)
	created := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO drivers(id) VALUES($1)`, driver); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,round_no,next_match_at) VALUES($1,$2,$3,'REST_01','A','B',1,'DRIVER_ASSIGNED',2,$4,$5,$7,'fixture',$6,1,$4)`, delivery, event.OrderID, uuid.New(), created, created.Add(5*time.Minute), make([]byte, 32), event.CorrelationID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at) VALUES($1,$2,$3,1,'ACCEPTED',2,$4,$5)`, offer, delivery, driver, created, created.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO driver_availability(driver_id,zone_id,status,version,updated_at) VALUES($1,'A','BUSY',3,$2)`, driver, created); err != nil {
		t.Fatal(err)
	}
	crash := errors.New("stop before offset commit")
	if err := poll(func(ctx context.Context, r domain.BrokerRecord) error {
		if err := intake.Consume(ctx, r); err != nil {
			return err
		}
		return crash
	}); !errors.Is(err, crash) {
		t.Fatalf("expected durable deferral before crash: %v", err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset)
	if err := poll(intake.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset+1)
	for n := 0; n < 8; n++ {
		admin("UPDATE delivery_diagnostics SET next_attempt_at=clock_timestamp() WHERE disposition='PENDING'")
		if worked, err := intake.ReplayDue(ctx); !worked || err != nil {
			t.Fatalf("retry %d: %v %v", n, worked, err)
		}
	}
	var ready bool
	if err := database.Admin.QueryRow(ctx, `SELECT attempts=8 AND disposition='QUARANTINED' AND event_bytes=$1
 AND jsonb_array_length(event_headers)=1 AND NOT EXISTS(SELECT FROM pickup_permissions)
 AND NOT EXISTS(SELECT FROM outbox_events) FROM delivery_diagnostics WHERE event_id=$2`, raw, event.EventID).Scan(&ready); err != nil || !ready {
		t.Fatalf("exhausted %t %v", ready, err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='QUARANTINED' AND event_bytes=$4 AND reason='INVALID_EVENT'
 AND NOT redrive_case($1,$2,$3,'INVALID_INPUT') FROM inspect_case($1,$2,$3)`, broken.Topic, broken.Partition, broken.Offset, broken.Value).Scan(&ready); err != nil || !ready {
		t.Fatalf("poison lost or eligible %v %v", ready, err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO assignments(id,delivery_id,driver_id,offer_id,accepted_at) VALUES($1,$2,$3,$4,$5)`, assignment, delivery, driver, offer, created); err != nil {
		t.Fatal(err)
	}

	const claim = "SELECT redrive_case($1,$2,$3,'ASSIGNMENT_RESTORED')"
	args := []any{rec.Topic, rec.Partition, rec.Offset}
	if _, err := database.Runtime.Exec(ctx, claim, args...); err == nil {
		t.Fatal("runtime could redrive")
	}
	start := make(chan struct{})
	result := make(chan bool, 2)
	for range 2 {
		go func() {
			<-start
			var ok bool
			if err := database.Admin.QueryRow(ctx, claim, args...).Scan(&ok); err != nil {
				t.Error(err)
			}
			result <- ok
		}()
	}
	close(start)
	if (<-result) == (<-result) {
		t.Fatal("expected one successful claim")
	}
	if worked, err := intake.ReplayDue(ctx); !worked || err != nil {
		t.Fatalf("redrive %t %v", worked, err)
	}
	produce(raw)
	if err := poll(intake.Consume); err != nil {
		t.Fatal(err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='APPLIED' AND redrive_actor='admin' AND resolved_at IS NOT NULL
 AND consumer_name=$2 AND fingerprint=sha256($3::bytea) AND correlation_id=$4 AND redrive_reason='ASSIGNMENT_RESTORED'
 AND (SELECT count(*) FROM pickup_permissions)=1 AND (SELECT grant_event_id FROM pickup_permissions)=event_id
 AND NOT EXISTS (SELECT FROM outbox_events) FROM delivery_diagnostics WHERE event_id=$1`, event.EventID, messaging.DeliveryGroup, raw, event.CorrelationID).Scan(&ready); err != nil || !ready {
		t.Fatalf("resolved %t %v", ready, err)
	}
	t.Logf("partition %d, poison offset %d, crash offset %d, eight retries, one claim and one outcome", rec.Partition, broken.Offset, rec.Offset)
}

func checkOffset(t *testing.T, ctx context.Context, client *kgo.Client, record *kgo.Record, want int64) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: messaging.DeliveryGroup, MemberEpoch: -1, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: record.Topic, Partitions: []int32{record.Partition}}}}}
	res, err := req.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Groups) != 1 || res.Groups[0].ErrorCode != 0 || len(res.Groups[0].Topics) != 1 || len(res.Groups[0].Topics[0].Partitions) != 1 {
		t.Fatal("missing Kafka offset")
	}
	p := res.Groups[0].Topics[0].Partitions[0]
	if p.ErrorCode != 0 || p.Partition != record.Partition || p.Offset != want {
		t.Fatalf("offset=%d want=%d code=%d", p.Offset, want, p.ErrorCode)
	}
}
